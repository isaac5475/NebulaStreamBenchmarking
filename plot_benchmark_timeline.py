#!/usr/bin/env python3
"""
Per-query benchmark timeline: latency, Kafka consumer lag, CPU and memory for
one run directory, on one shared "seconds since run start" axis.

This is the figure to read when explaining *why* a latency curve looks the way
it does -- lag rising means the bridge is behind the generator, CPU flattening
at the worker's limit means the worker is saturated, and a latency series that
simply stops means the pipeline went quiet.

Inputs (auto-discovered inside run_dir; the current fixed names are preferred,
the older timestamped names are still accepted):
  latency_output.log            raw rtracker output (see benchmark_analysis.py)
  kafka_lag.csv  / <ts>.csv     timestamp,event_type,partition,current_offset,
                                log_end_offset,lag,detail
  resources.csv  / resources_<ts>.csv
                                timestamp,namespace,pod,cpu,memory
  run_metadata.json             used for datagen_start_epoch and the requested
                                window length, so the x-axis covers the window
                                that was *asked for* rather than only the part
                                that produced output

Latency is bucketed to --bucket-seconds because plotting millions of per-tuple
points against a handful of infra samples is unreadable and slow. Use
latency-plotter.py for full-resolution single-run inspection.
"""

import argparse
import json
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from benchmark_analysis import (
    load_input_curve,
    rate_series,
    GRID,
    INK_PRIMARY,
    INK_SECONDARY,
    SERIES_COLORS,
    apply_plot_style,
    find_kafka_lag_csv,
    find_latency_log,
    find_resources_csv,
    load_run_metadata,
    parse_cpu_millicores,
    parse_latency_log,
    parse_mem_mib,
    short_label,
)

from pathlib import Path

# Default pod groups for the resource panels. Each group is drawn as its own
# line -- summing the worker together with any replicas hides which component
# is actually saturating.
#
# kafka-tcp-bridge, rtracker-nebula and the kafka broker (my-cluster-*) are
# deliberately excluded: they're infra/measurement scaffolding, not part of
# the utilization we're characterizing. nebula-cli is included since it's a
# Nebula-side instance.
DEFAULT_POD_GROUPS = {
    "nebula-worker": "nebula-worker",
    "nebula-cli": "nebula-cli",
    "datagen": "datagen",
}


def load_resources(path, pod_groups):
    if path is None:
        return pd.DataFrame()
    df = pd.read_csv(path, dtype=str)
    if df.empty or "pod" not in df.columns:
        return pd.DataFrame()
    df = df[df["pod"].astype(str) != "NA"].copy()
    if df.empty:
        return df
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df["cpu_m"] = df["cpu"].map(parse_cpu_millicores)
    df["mem_mi"] = df["memory"].map(parse_mem_mib)

    def label(pod):
        for name, prefix in pod_groups.items():
            if str(pod).startswith(prefix):
                return name
        return None

    df["group"] = df["pod"].map(label)
    df = df.dropna(subset=["group", "ts"])
    # Sum across replicas within a group (8 bridge pods -> one bridge line).
    return df.groupby(["group", "ts"], as_index=False)[["cpu_m", "mem_mi"]].sum()


def load_kafka_lag(path):
    if path is None:
        return pd.DataFrame()
    df = pd.read_csv(path, dtype=str)
    if df.empty or "event_type" not in df.columns:
        return pd.DataFrame()
    df = df[(df["event_type"] == "kafka_lag") & (df["partition"] != "NA")].copy()
    if df.empty:
        return df
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df["lag"] = pd.to_numeric(df["lag"], errors="coerce")
    df = df.dropna(subset=["ts", "lag"])
    if df.empty:
        return df
    # Total lag across all partitions at each sample instant. Samples where the
    # broker exec timed out on some partitions would otherwise read as a dip,
    # so the partition count is carried along and used to mask partial samples.
    agg = df.groupby("ts").agg(lag=("lag", "sum"), partitions=("partition", "nunique")).reset_index()
    return agg


def bucket_latency(trace, bucket_seconds, t0_ms):
    if trace.count == 0:
        return pd.DataFrame(columns=["t", "mean", "p95"])
    seconds = (trace.sink_ts_ms - t0_ms) / 1000.0
    buckets = np.floor(seconds / bucket_seconds).astype(np.int64)
    frame = pd.DataFrame({"bucket": buckets, "lat": trace.latency_ms})
    grouped = frame.groupby("bucket")["lat"]
    out = grouped.agg(mean="mean", p95=lambda s: s.quantile(0.95)).reset_index()
    out["t"] = out["bucket"] * bucket_seconds
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir", help="e.g. benchmark_results/<suite>/<QUERY_NAME>/")
    parser.add_argument("-o", "--output", required=True, help="output image path")
    parser.add_argument("--bucket-seconds", type=int, default=5,
                        help="latency bucket width in seconds (default: 5, matching the infra poll cadence)")
    parser.add_argument("--title", default=None,
                        help="figure title (default: the run directory name)")
    args = parser.parse_args()

    run_dir = Path(args.run_dir)
    latency_path = find_latency_log(run_dir)
    if latency_path is None:
        sys.exit(f"error: no latency_output.log(.gz) found in {run_dir}")

    metadata = load_run_metadata(run_dir)

    trace = parse_latency_log(latency_path, name=run_dir.name)
    if trace.count == 0:
        sys.exit(f"error: no parseable lines in {latency_path}")

    res = load_resources(find_resources_csv(run_dir), DEFAULT_POD_GROUPS)
    lag_csv = find_kafka_lag_csv(run_dir)
    lag = load_kafka_lag(lag_csv)

    # t=0 is the first record reaching Kafka -- the same anchor the flink
    # harness uses -- so a run that produced no sink output for its first N
    # seconds shows that as empty space rather than silently shifting the whole
    # series left. `datagen_start_epoch` is the pre-alignment field name.
    anchor = metadata.get("production_start_epoch") or metadata.get("datagen_start_epoch")
    if anchor:
        t0_ms = int(anchor) * 1000
    else:
        candidates = [trace.t0_ms]
        if not res.empty:
            candidates.append(int(res["ts"].min().timestamp() * 1000))
        if not lag.empty:
            candidates.append(int(lag["ts"].min().timestamp() * 1000))
        t0_ms = min(candidates)

    window = float(metadata.get("observe_seconds_requested")
                   or metadata.get("requested_duration_seconds") or 0)

    def secs(ts_series):
        return (ts_series.astype("int64") / 1e6 - t0_ms) / 1000.0

    lat = bucket_latency(trace, args.bucket_seconds, t0_ms)

    panels = 5
    fig, axes = plt.subplots(panels, 1, figsize=(13, 3.1 * panels), sharex=True)
    fig.patch.set_facecolor("#ffffff")

    coverage = trace.span_seconds
    coverage_pct = (100.0 * coverage / window) if window else float("nan")

    # --- Panel 0: offered load ---------------------------------------------
    # Reconstructed from the broker high watermark by the same functions the
    # flink harness uses (see benchmark_analysis.load_input_curve), 10s window,
    # so this panel is directly comparable to the flink figure. The lag panel
    # below answers a different question -- how far BEHIND the consumer is --
    # and cannot substitute for it.
    ax = axes[0]
    samples, _ = load_input_curve(str(lag_csv) if lag_csv else None)
    series = rate_series(samples, window_s=10) if samples else []
    if series:
        rate_t = [(t * 1000.0 - t0_ms) / 1000.0 for t, _ in series]
        rate_v = [r for _, r in series]
        ax.plot(rate_t, rate_v, color=SERIES_COLORS[0], linewidth=2,
                label="produced into Kafka (10s window)")
        dg = metadata.get("datagen") or {}
        if dg.get("data_rate_per_period") and dg.get("period_ms"):
            design = dg["data_rate_per_period"] / (dg["period_ms"] / 1000.0)
            ax.axhline(design, color=INK_SECONDARY, linestyle="--", linewidth=1.2,
                       label=f"configured mean {design:,.0f} rec/s")
        ax.set_ylim(bottom=0)
        ax.legend(frameon=False, fontsize=9, labelcolor=INK_SECONDARY)
    else:
        # No broker in the data path (the 3-worker union topology) or no usable
        # polls. Saying so beats an empty axis the reader has to interpret.
        ax.text(0.5, 0.5, "no broker offsets in this run — offered load not measurable",
                transform=ax.transAxes, ha="center", color=INK_SECONDARY, fontsize=10)
    apply_plot_style(ax, title="Offered load (from Kafka log_end_offset)",
                     ylabel="Records / s")

    # --- Panel 1: latency ---------------------------------------------------
    ax = axes[1]
    ax.plot(lat["t"], lat["mean"], color=SERIES_COLORS[0], linewidth=2, label="mean")
    ax.plot(lat["t"], lat["p95"], color=SERIES_COLORS[1], linewidth=2, label="p95")
    apply_plot_style(ax, title=f"End-to-end latency — {short_label(run_dir.name)}",
                     ylabel="Latency (ms, log scale)")
    ax.set_yscale("log")
    ax.legend(frameon=False, fontsize=9, labelcolor=INK_SECONDARY)

    # --- Panel 2: Kafka consumer lag ---------------------------------------
    ax = axes[2]
    if not lag.empty:
        full = lag["partitions"].max()
        complete = lag[lag["partitions"] == full]
        partial = lag[lag["partitions"] < full]
        ax.plot(secs(complete["ts"]), complete["lag"], color=SERIES_COLORS[2], linewidth=2,
                label=f"total lag ({full} partitions)")
        if not partial.empty:
            # Drawn but visually demoted: these samples are missing partitions
            # because the broker-side describe timed out, so their totals are
            # an undercount and must not be read as the lag dropping.
            ax.scatter(secs(partial["ts"]), partial["lag"], s=12, color=GRID,
                       label="partial sample (some partitions timed out)")
        ax.legend(frameon=False, fontsize=9, labelcolor=INK_SECONDARY)
    else:
        ax.text(0.5, 0.5, "no Kafka lag samples in this run", transform=ax.transAxes,
                ha="center", color=INK_SECONDARY, fontsize=10)
    apply_plot_style(ax, title="Kafka consumer lag (kafka-tcp-bridge groups)",
                     ylabel="Messages behind")

    # --- Panel 3: CPU --------------------------------------------------------
    # CPU and memory are separate measures on different scales, so they get
    # their own panel each rather than a second y-axis on one.
    ax = axes[3]
    if not res.empty:
        for i, (group, frame) in enumerate(sorted(res.groupby("group"))):
            ax.plot(secs(frame["ts"]), frame["cpu_m"],
                    color=SERIES_COLORS[i % len(SERIES_COLORS)], linewidth=2, label=group)
        ax.legend(frameon=False, fontsize=9, ncol=3, labelcolor=INK_SECONDARY)
    else:
        ax.text(0.5, 0.5, "no resource samples in this run", transform=ax.transAxes,
                ha="center", color=INK_SECONDARY, fontsize=10)
    apply_plot_style(ax, title="CPU by component (summed over replicas)",
                     ylabel="CPU (millicores)")

    # --- Panel 4: memory ----------------------------------------------------
    # Same groups/scale as the CPU panel -- kept as its own panel (rather than
    # a second y-axis on panel 3) since CPU and memory are different units,
    # but folded into this one figure rather than a separate companion file.
    ax = axes[4]
    if not res.empty:
        for i, (group, frame) in enumerate(sorted(res.groupby("group"))):
            ax.plot(secs(frame["ts"]), frame["mem_mi"],
                    color=SERIES_COLORS[i % len(SERIES_COLORS)], linewidth=2, label=group)
        ax.legend(frameon=False, fontsize=9, ncol=3, labelcolor=INK_SECONDARY)
    else:
        ax.text(0.5, 0.5, "no resource samples in this run", transform=ax.transAxes,
                ha="center", color=INK_SECONDARY, fontsize=10)
    apply_plot_style(ax, title="Memory by component (summed over replicas)",
                     xlabel="Seconds since datagen start", ylabel="Memory (MiB)")

    if window:
        for ax in axes:
            ax.set_xlim(0, window)
            ax.axvspan(coverage, window, color=GRID, alpha=0.35, lw=0)
        axes[1].annotate(
            f"sink output covers {coverage:.0f}s of the {window:.0f}s window ({coverage_pct:.0f}%)",
            xy=(0.99, 0.94), xycoords="axes fraction", ha="right", va="top",
            fontsize=9, color=INK_PRIMARY,
        )

    fig.suptitle(f"{args.title or run_dir.name} — {trace.count:,} sink tuples", x=0.005,
                 ha="left", fontsize=13, color=INK_PRIMARY)
    fig.tight_layout(rect=(0, 0, 1, 0.98))
    os.makedirs(os.path.dirname(os.path.abspath(args.output)) or ".", exist_ok=True)
    fig.savefig(args.output, dpi=150, facecolor="#ffffff")
    print(f"wrote {args.output}")


if __name__ == "__main__":
    main()
