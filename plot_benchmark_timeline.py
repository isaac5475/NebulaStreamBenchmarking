#!/usr/bin/env python3
"""
Per-query benchmark timeline: latency, CPU and memory for one run directory, on
one shared "seconds since run start" axis.

This is the figure to read when explaining *why* a latency curve looks the way
it does -- CPU flattening at a worker's limit means that worker is saturated, a
single worker pulling away from the others means the partitioning is skewed, and
a latency series that simply stops means the pipeline went quiet.

CPU and memory are drawn PER POD, not summed per component. With three workers
each filtering its own sensors, the whole point is whether they carry equal
load: summing them into one "nebula-worker" line hides exactly the skew the
figure exists to show. Balanced workers make that hard to draw: their curves
coincide, so each series carries a distinct marker at a staggered offset (see
series_style/marker_every) and every coincident line stays countable.

Only the system under test is plotted -- the workers and the CLI. The load
generators and the latency tracker are benchmark apparatus: they exist to
create and measure the load, so their resource use characterises the harness
rather than NebulaStream, and putting them on the same axis invites reading
harness cost as system cost. They also dominate the scale (a generator holds
its whole CSV partition in memory, ~2 GB, several times a worker's footprint),
which compresses the very worker differences the figure is for.

The Kafka consumer-lag panel is gone along with Kafka itself: the generators now
feed the workers over plain TCP, so there is no broker to ask and no lag series
to record.

Inputs (auto-discovered inside run_dir; the current fixed names are preferred,
the older timestamped names are still accepted):
  latency_output.log            raw rtracker output (see benchmark_analysis.py)
  resources.csv  / resources_<ts>.csv
                                timestamp,namespace,pod,cpu,memory
  run_metadata.json             used for production_start_epoch and the
                                requested window length, so the x-axis covers
                                the window that was *asked for* rather than only
                                the part that produced output

Latency is bucketed to --bucket-seconds because plotting millions of per-tuple
points against a handful of infra samples is unreadable and slow. Use
latency-plotter.py for full-resolution single-run inspection.
"""

import argparse
import os
import re
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from benchmark_analysis import (
    find_kafka_lag_csv,
    load_input_curve,
    rate_series,
    GRID,
    INK_PRIMARY,
    INK_SECONDARY,
    SERIES_COLORS,
    apply_plot_style,
    find_latency_log,
    find_resources_csv,
    load_run_metadata,
    parse_cpu_millicores,
    parse_latency_log,
    parse_mem_mib,
    short_label,
)

from pathlib import Path

# A Deployment pod is "<deployment>-<replicaset-hash>-<suffix>", so the
# per-instance deployments produce e.g. nebula-worker-2-54bfff54f9-95qdh. The
# trailing two segments are what distinguishes them from the PRE-MIGRATION
# single-worker deployment, whose pods look like nebula-worker-564559f5c6-scqc8:
# that name also begins with "nebula-worker-" followed by digits, so a lax
# pattern captures "564559" and invents a phantom "worker-564559" series. That
# pod is still present in resource CSVs on this cluster (the old Deployment was
# deliberately left running), so this is not hypothetical.
WORKER_RE = re.compile(r"^nebula-worker-(\d+)-[a-z0-9]+-[a-z0-9]+$")
CLI_RE = re.compile(r"^nebula-cli-[a-z0-9]+-[a-z0-9]+$")
SINGLE_WORKER_RE = re.compile(r"^nebula-worker-[a-z0-9]+-[a-z0-9]+$")
BRIDGE_RE = re.compile(r"^kafka-tcp-bridge-\d+$")

# Marker shapes for the per-pod resource panels, one per worker instance. Shape
# is the cue that survives what colour and width do not: exported greyscale, a
# reader with colour-vision deficiency, and -- the case this figure keeps hitting
# -- perfectly balanced workers whose curves sit on top of one another.
# Identical to the flink harness's MARKERS list (luftdaten-flink/
# plot_benchmark_timeline.py), so a NebulaStream CPU/memory panel and a Flink
# one carry the same shapes for the same series index and can be read side by
# side in the thesis without a per-figure key.
WORKER_MARKERS = ["o", "s", "^", "D", "v", "P", "X", "*"]
CLI_MARKER = "x"

# Roughly how many markers each series gets across a panel. Enough to follow a
# line through a crossing, few enough that the markers do not become the line.
MARKERS_PER_SERIES = 14

# nebula-datagen-run-*, rtracker-nebula and the kafka-namespace pods are
# deliberately excluded: they are benchmark apparatus, not the system under
# test. The generators in particular would dominate the memory axis -- each
# holds its entire CSV partition resident, around 2 GB against a worker's few
# hundred MB -- and flatten the worker curves this figure exists to compare.
# (rtracker is nonetheless a real bottleneck here, serialising every sink write
# through one mutex, so add it deliberately if you are chasing tail latency
# rather than worker utilisation.)


def classify(pod):
    """Map a pod name to a series label, or None to leave it out of the plot.

    Handles both NebulaStream topologies with one classifier so the two produce
    comparable figures: the distributed one names its workers
    nebula-worker-<N>-<rs>-<id>, the single-worker (kafka-bridge) one just
    nebula-worker-<rs>-<id>, which is series worker-1. Bridge replicas are one
    series -- eight lines for eight replicas of the same apparatus would bury
    the worker curve this panel exists to show.
    """
    pod = str(pod)
    m = WORKER_RE.match(pod)
    if m:
        return f"worker-{int(m.group(1))}"
    if SINGLE_WORKER_RE.match(pod):
        return "worker-1"
    if CLI_RE.match(pod):
        return "cli"
    if BRIDGE_RE.match(pod):
        return "bridge"
    return None


def series_style(label):
    """(colour, linestyle, linewidth, z-order, marker) for a series label.

    Line WIDTH descends with the instance number, and later instances are drawn
    on top. When the instances are balanced -- which is the goal of the
    sensor-partitioned split -- their curves coincide exactly, and equal-width
    lines mean only the last one drawn is visible. A reader then cannot tell a
    perfectly balanced run from one where two workers are missing entirely.
    Descending widths make every coincident series legible as a band.

    Width alone stops working once the curves are *exactly* coincident for a
    long stretch: the band is then a single fat line with no way to count what
    is in it. The MARKER carries that information -- each series gets its own
    shape at its own offset along x (see marker_every), so an overlap reads as
    an alternating run of circles, squares and triangles rather than as one
    line.
    """
    if label.startswith("worker-"):
        idx = int(label.split("-")[1]) - 1
        return (SERIES_COLORS[idx % len(SERIES_COLORS)], "-", 3.4 - 0.9 * idx,
                3 + idx, WORKER_MARKERS[idx % len(WORKER_MARKERS)])
    if label == "bridge":
        # Apparatus, not the system under test: dashed and behind the workers.
        return INK_SECONDARY, "--", 1.6, 2, "P"
    return INK_SECONDARY, "-", 2.0, 10, CLI_MARKER


def marker_every(points, position, total):
    """`markevery` for series `position` of `total`, over `points` samples.

    Every series shares one stride so the markers stay evenly spaced, but each
    starts at a different offset within that stride. Coincident curves therefore
    never place their markers on the same sample: the shapes interleave along
    the shared line instead of stacking into an unreadable blob at one point.
    """
    if points <= 0:
        return None
    stride = max(total, round(points / MARKERS_PER_SERIES))
    return (position * stride // max(total, 1)) % stride, stride


def sort_key(label):
    """workers first, then cli; numerically within a kind."""
    kind = {"worker": 0, "cli": 1, "bridge": 2}.get(label.split("-")[0], 3)
    num = int(label.split("-")[1]) if "-" in label and label.split("-")[1].isdigit() else 0
    return (kind, num)


def load_resources(path):
    if path is None:
        return pd.DataFrame(), []
    df = pd.read_csv(path, dtype=str)
    if df.empty or "pod" not in df.columns:
        return pd.DataFrame(), []
    df = df[df["pod"].astype(str) != "NA"].copy()
    if df.empty:
        return df, []
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df["cpu_m"] = df["cpu"].map(parse_cpu_millicores)
    df["mem_mi"] = df["memory"].map(parse_mem_mib)
    df["series"] = df["pod"].map(classify)

    # A pod that looks like part of this topology but does not match the
    # expected name shape is reported rather than silently dropped -- that is
    # how a renamed Deployment would quietly disappear from every figure.
    unmatched = sorted({
        p for p in df.loc[df["series"].isna(), "pod"].astype(str).unique()
        if p.startswith(("nebula-worker", "nebula-cli"))
    })

    df = df.dropna(subset=["series", "ts"])
    # One pod per series in normal operation; the groupby only matters if a pod
    # was replaced mid-run and two overlap for a sample or two.
    return df.groupby(["series", "ts"], as_index=False)[["cpu_m", "mem_mi"]].sum(), unmatched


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


def draw_resource_panel(ax, res, column, title, ylabel, xlabel=None):
    """Draw one per-pod panel. Returns (handles, labels) for a figure legend.

    No per-axes legend: both resource panels carry the same series, so one
    figure-level legend describes them both and nothing is drawn on top of the
    data (the previous per-axes legend landed in the middle of the CPU curves).
    """
    if res.empty:
        ax.text(0.5, 0.5, "no resource samples in this run", transform=ax.transAxes,
                ha="center", color=INK_SECONDARY, fontsize=10)
        apply_plot_style(ax, title=title, ylabel=ylabel, xlabel=xlabel)
        return [], []
    handles, labels = [], []
    groups = sorted(res.groupby("series"), key=lambda kv: sort_key(kv[0]))
    for position, (label, frame) in enumerate(groups):
        colour, style, width, z, marker = series_style(label)
        frame = frame.sort_values("ts")
        line, = ax.plot(frame["secs"], frame[column], color=colour, linestyle=style,
                        linewidth=width, label=label, zorder=z,
                        alpha=1.0 if style == "-" else 0.85,
                        marker=marker, markersize=6.0,
                        markevery=marker_every(len(frame), position, len(groups)),
                        markeredgecolor="#ffffff", markeredgewidth=0.9,
                        markerfacecolor=colour)
        handles.append(line)
        labels.append(label)
    apply_plot_style(ax, title=title, ylabel=ylabel, xlabel=xlabel)
    return handles, labels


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
    # A concurrent run holds one log per query instead of a single
    # latency_output.log. Offered load, CPU and memory are properties of the
    # shared worker, so the right figure is the single-query one with several
    # latency series rather than N separate figures: it shows every query
    # against the infrastructure they are all contending for.
    latency_path = find_latency_log(run_dir)
    per_query = [] if latency_path else sorted(run_dir.glob("latency_output_*.log*"))
    if latency_path is None and not per_query:
        sys.exit(f"error: no latency_output.log(.gz) found in {run_dir}")

    metadata = load_run_metadata(run_dir)

    traces = []
    if per_query:
        for log in per_query:
            slug = log.name[len("latency_output_"):].split(".")[0]
            t = parse_latency_log(log, name=slug)
            if t.count:
                traces.append((slug, t))
        if not traces:
            sys.exit(f"error: no parseable lines in any of {len(per_query)} logs")
        trace = max((t for _, t in traces), key=lambda t: t.count)
    else:
        trace = parse_latency_log(latency_path, name=run_dir.name)
        if trace.count == 0:
            sys.exit(f"error: no parseable lines in {latency_path}")
        traces = [(run_dir.name, trace)]

    res, unmatched = load_resources(find_resources_csv(run_dir))
    for pod in unmatched:
        print(f"note: pod {pod!r} did not match any known series and is not plotted",
              file=sys.stderr)

    # t=0 is the first record reaching the sink -- the same anchor the flink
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
        t0_ms = min(candidates)

    window = float(metadata.get("observe_seconds_requested")
                   or metadata.get("requested_duration_seconds") or 0)

    if not res.empty:
        res = res.copy()
        res["secs"] = (res["ts"].astype("int64") / 1e6 - t0_ms) / 1000.0

    lat = bucket_latency(trace, args.bucket_seconds, t0_ms)

    # Offered load and consumer lag both come from the Kafka broker, so both
    # exist or neither does. The distributed topology feeds workers straight
    # over TCP (kafka.enabled: false) and has no broker at all -- drawing two
    # "not measurable" panels there would be noise, so the Kafka panels appear
    # only when there is a broker in the data path. CPU and memory are drawn
    # identically either way, which is what makes the two topologies
    # comparable.
    lag_csv = find_kafka_lag_csv(run_dir)
    offered = rate_series(load_input_curve(str(lag_csv) if lag_csv else None)[0],
                          window_s=10)
    lag = load_kafka_lag(lag_csv) if lag_csv else pd.DataFrame()
    has_kafka = bool(offered) or not lag.empty

    panels = 5 if has_kafka else 3
    fig, axes = plt.subplots(panels, 1, figsize=(13, 3.1 * panels), sharex=True)
    fig.patch.set_facecolor("#ffffff")

    coverage = trace.span_seconds
    coverage_pct = (100.0 * coverage / window) if window else float("nan")

    # --- Kafka panels, only with a broker in the path -----------------------
    if has_kafka:
        ax = axes[0]
        if offered:
            ax.plot([(t * 1000.0 - t0_ms) / 1000.0 for t, _ in offered],
                    [r for _, r in offered], color=SERIES_COLORS[0], linewidth=2,
                    label="produced into Kafka (10s window)")
            dg = metadata.get("datagen") or {}
            if dg.get("data_rate_per_period") and dg.get("period_ms"):
                design = dg["data_rate_per_period"] / (dg["period_ms"] / 1000.0)
                ax.axhline(design, color=INK_SECONDARY, linestyle="--", linewidth=1.2,
                           label=f"configured mean {design:,.0f} rec/s")
            ax.set_ylim(bottom=0)
            ax.legend(frameon=False, fontsize=9, labelcolor=INK_SECONDARY)
        apply_plot_style(ax, title="Offered load (from Kafka log_end_offset)",
                         ylabel="Records / s")

        ax = axes[2]
        if not lag.empty:
            full = lag["partitions"].max()
            complete = lag[lag["partitions"] == full]
            partial = lag[lag["partitions"] < full]
            ax.plot((complete["ts"].astype("int64") / 1e6 - t0_ms) / 1000.0,
                    complete["lag"], color=SERIES_COLORS[2], linewidth=2,
                    label=f"total lag ({full} partitions)")
            if not partial.empty:
                ax.scatter((partial["ts"].astype("int64") / 1e6 - t0_ms) / 1000.0,
                           partial["lag"], s=12, color=GRID,
                           label="partial sample (some partitions timed out)")
            ax.legend(frameon=False, fontsize=9, labelcolor=INK_SECONDARY)
        apply_plot_style(ax, title="Kafka consumer lag", ylabel="Messages behind")

    # --- latency ------------------------------------------------------------
    ax = axes[1 if has_kafka else 0]
    if len(traces) > 1:
        # p95 per query. Mean as well would be ten lines on one log axis; p95 is
        # the series that shows contention, and the per-query summary plots
        # beside this figure carry the full distribution.
        for i, (slug, t) in enumerate(traces):
            lt = bucket_latency(t, args.bucket_seconds, t0_ms)
            ax.plot(lt["t"], lt["p95"], color=SERIES_COLORS[i % len(SERIES_COLORS)],
                    linewidth=1.8, marker=WORKER_MARKERS[i % len(WORKER_MARKERS)],
                    markersize=5, markevery=marker_every(len(lt), i, len(traces)),
                    markeredgecolor="#ffffff", markeredgewidth=0.8,
                    label=f"{slug} p95")
    else:
        ax.plot(lat["t"], lat["mean"], color=SERIES_COLORS[0], linewidth=2, label="mean")
        ax.plot(lat["t"], lat["p95"], color=SERIES_COLORS[1], linewidth=2, label="p95")
    apply_plot_style(ax, title=f"End-to-end latency — {short_label(run_dir.name)}",
                     ylabel="Latency (ms, log scale)")
    ax.set_yscale("log")
    ax.legend(frameon=False, fontsize=9, labelcolor=INK_SECONDARY)

    # --- Panels 2 and 3: CPU then memory, per pod ---------------------------
    # Separate panels rather than a second y-axis, since millicores and MiB do
    # not share a scale.
    cpu_ax, mem_ax = (axes[3], axes[4]) if has_kafka else (axes[1], axes[2])
    handles, labels = draw_resource_panel(
        cpu_ax, res, "cpu_m",
        "CPU per pod (system under test only; one marker shape per pod, line width descends with worker number)",
        "CPU (millicores)")
    draw_resource_panel(
        mem_ax, res, "mem_mi",
        "Memory per pod (system under test only)",
        "Memory (MiB)", xlabel="Seconds since first sink record")

    if window:
        for ax in axes:
            ax.set_xlim(0, window)
            ax.axvspan(coverage, window, color=GRID, alpha=0.35, lw=0)
        axes[1 if has_kafka else 0].annotate(
            f"sink output covers {coverage:.0f}s of the {window:.0f}s window ({coverage_pct:.0f}%)",
            xy=(0.99, 0.94), xycoords="axes fraction", ha="right", va="top",
            fontsize=9, color=INK_PRIMARY,
        )

    fig.suptitle(f"{args.title or run_dir.name} — {trace.count:,} sink tuples", x=0.005,
                 ha="left", fontsize=13, color=INK_PRIMARY)
    if handles:
        fig.legend(handles, labels, loc="lower center", ncol=min(len(labels), 7),
                   frameon=False, fontsize=9, labelcolor=INK_SECONDARY,
                   bbox_to_anchor=(0.5, 0.0))
        fig.tight_layout(rect=(0, 0.035, 1, 0.98))
    else:
        fig.tight_layout(rect=(0, 0, 1, 0.98))
    os.makedirs(os.path.dirname(os.path.abspath(args.output)) or ".", exist_ok=True)
    fig.savefig(args.output, dpi=150, facecolor="#ffffff")
    print(f"wrote {args.output}")


if __name__ == "__main__":
    main()
