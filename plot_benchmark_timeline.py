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
    SERIES_COLORS,
    find_latency_log,
    find_resources_csv,
    load_run_metadata,
    parse_cpu_millicores,
    parse_latency_log,
    parse_mem_mib,
    short_label,
)

from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import thesis_figstyle as fs  # noqa: E402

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


# Set per run by load_resources(): True when the sample set contains numbered
# workers, i.e. this is the distributed topology.
_has_numbered_workers = False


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
        # Only when this run has no numbered workers. Both topologies can leave
        # pods on the same cluster -- a stray nebula-worker-<rs>-<id> from the
        # bridge topology was still resident during the 3-worker rerun -- and
        # mapping it to worker-1 unconditionally draws a phantom fourth series
        # next to the real nebula-worker-1. The numbered form wins when present.
        return "worker-1" if not _has_numbered_workers else None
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
        return (SERIES_COLORS[idx % len(SERIES_COLORS)], "-", max(2.2 - 0.6 * idx, 0.8),
                3 + idx, WORKER_MARKERS[idx % len(WORKER_MARKERS)])
    if label == "bridge":
        # Apparatus, not the system under test: dashed and behind the workers.
        return fs.INK_MUTED, "--", fs.LW_SECONDARY, 2, "P"
    return fs.INK_MUTED, "-", fs.LW_DATA, 10, CLI_MARKER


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
    global _has_numbered_workers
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
    _has_numbered_workers = bool(df["pod"].astype(str).map(
        lambda p: WORKER_RE.match(p) is not None).any())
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
    out = grouped.agg(mean="mean", p95=lambda s: s.quantile(0.95))
    # Empty buckets stay in as NaN, as in the Flink timeline: they are where no
    # record reached the sink, and the line must break there, not bridge it.
    out = out.reindex(range(int(out.index.min()), int(out.index.max()) + 1)).reset_index()
    out = out.rename(columns={"index": "bucket"})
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
                ha="center", color=fs.INK_MUTED, fontsize=fs.BASE_PT)
        fs.style_axis(ax, ylabel, title)
        return [], []
    handles, labels = [], []
    groups = sorted(res.groupby("series"), key=lambda kv: sort_key(kv[0]))
    for position, (label, frame) in enumerate(groups):
        colour, style, width, z, marker = series_style(label)
        frame = frame.sort_values("ts")
        x, y = fs.break_gaps(frame["secs"], frame[column])
        line, = ax.plot(x, y, color=colour, linestyle=style,
                        linewidth=width, label=label, zorder=z,
                        alpha=1.0 if style == "-" else 0.85,
                        marker=marker, markersize=3.5,
                        markevery=marker_every(len(frame), position, len(groups)),
                        markeredgecolor="#ffffff", markeredgewidth=0.5,
                        markerfacecolor=colour)
        handles.append(line)
        labels.append(label)
    fs.style_axis(ax, ylabel, title)
    return handles, labels


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir", help="e.g. benchmark_results/<suite>/<QUERY_NAME>/")
    parser.add_argument("-o", "--output", required=True, help="output image path")
    parser.add_argument("--bucket-seconds", type=int, default=5,
                        help="latency bucket width in seconds (default: 5, matching the infra poll cadence)")
    parser.add_argument("--title", default=None,
                        help="figure title (default: none -- thesis figures carry their "
                        "title in the LaTeX caption)")
    args = parser.parse_args()
    fs.apply()

    run_dir = Path(args.run_dir)
    latency_path = find_latency_log(run_dir)
    if latency_path is None:
        sys.exit(f"error: no latency_output.log(.gz) found in {run_dir}")

    metadata = load_run_metadata(run_dir)

    trace = parse_latency_log(latency_path, name=run_dir.name)
    if trace.count == 0:
        sys.exit(f"error: no parseable lines in {latency_path}")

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

    # Same panel order as the Flink timeline: load at the top, then what the
    # system did with it, then the latency it produced at the bottom.
    names = (["input", "backlog"] if has_kafka else []) + ["cpu", "memory", "latency"]
    fig, axes = fs.timeline_figure(len(names), latency_last=True)
    ax_by = dict(zip(names, axes))
    x_label = fs.X_LABEL if anchor else fs.X_LABEL_FALLBACK

    coverage = trace.span_seconds
    coverage_pct = (100.0 * coverage / window) if window else float("nan")

    # --- Kafka panels, only with a broker in the path -----------------------
    if has_kafka:
        ax = ax_by["input"]
        if offered:
            x, y = fs.break_gaps([(t * 1000.0 - t0_ms) / 1000.0 for t, _ in offered],
                                 [r for _, r in offered])
            ax.plot(x, y, color=fs.C_OFFERED, linewidth=fs.LW_DATA,
                    label="produced into Kafka (10s mean)")
            dg = metadata.get("datagen") or {}
            if dg.get("data_rate_per_period") and dg.get("period_ms"):
                design = dg["data_rate_per_period"] / (dg["period_ms"] / 1000.0)
                ax.axhline(design, color=fs.C_REFERENCE, linestyle="--",
                           linewidth=fs.LW_REFERENCE,
                           label=f"configured mean {design:,.0f} rec/s")
            ax.set_ylim(bottom=0)
            fs.compact_numbers(ax)
        fs.style_axis(ax, fs.Y_RATE, fs.OFFERED_TITLE)
        fs.legend_top(ax, ncol=2)

        ax = ax_by["backlog"]
        if not lag.empty:
            full = lag["partitions"].max()
            complete = lag[lag["partitions"] == full]
            partial = lag[lag["partitions"] < full]
            x, y = fs.break_gaps((complete["ts"].astype("int64") / 1e6 - t0_ms) / 1000.0,
                                 complete["lag"])
            ax.plot(x, y, color=fs.C_BACKLOG, linewidth=fs.LW_DATA,
                    label=f"total lag ({full} partitions)")
            if not partial.empty:
                ax.scatter((partial["ts"].astype("int64") / 1e6 - t0_ms) / 1000.0,
                           partial["lag"], s=6, color=fs.GRID,
                           label="partial sample (some partitions timed out)")
            ax.set_ylim(bottom=0)
            fs.compact_numbers(ax)
        fs.style_axis(ax, fs.Y_RECORDS, "Backlog — Kafka consumer lag")
        fs.legend_top(ax, ncol=2)

    # --- CPU then memory, per pod ---------------------------------------------
    # Separate panels rather than a second y-axis, since millicores and MiB do
    # not share a scale.
    handles, labels = draw_resource_panel(
        ax_by["cpu"], res, "cpu_m",
        "CPU per pod (system under test only)", fs.Y_CPU)
    draw_resource_panel(
        ax_by["memory"], res, "mem_mi",
        "Memory per pod (system under test only)", fs.Y_MEM)
    # Both resource panels carry the same series, so one legend serves them,
    # placed in the CPU panel's headroom rather than on the data.
    if handles:
        cpu_ax = ax_by["cpu"]
        cpu_ax.set_ylim(bottom=0)
        fs.legend_top(cpu_ax, ncol=4, handles=handles, labels=labels)

    # --- latency ------------------------------------------------------------
    ax = ax_by["latency"]
    ax.plot(lat["t"], lat["mean"], color=fs.C_MEAN, linewidth=fs.LW_DATA,
            label=f"mean ({args.bucket_seconds}s buckets)")
    ax.plot(lat["t"], lat["p95"], color=fs.C_P95, linewidth=fs.LW_DATA, linestyle="--",
            label=f"p95 ({args.bucket_seconds}s buckets)")
    lat_title = "End-to-end latency (gaps: no records arrived)"
    if window:
        lat_title = (f"End-to-end latency — sink output covers {coverage:.0f}s "
                     f"of the {window:.0f}s window ({coverage_pct:.0f}%)")
    fs.style_axis(ax, fs.Y_LATENCY, lat_title)
    ax.set_yscale("log")
    fs.legend_top(ax, ncol=2)

    if window:
        for ax in axes:
            ax.set_xlim(0, window)
            ax.axvspan(coverage, window, color=fs.GRID, alpha=0.35, lw=0)
    axes[-1].set_xlabel(x_label, color=fs.INK_MUTED, fontsize=fs.BASE_PT)

    if args.title:
        fig.suptitle(args.title, x=0.005, ha="left", fontsize=fs.BASE_PT, color=fs.INK)
        fig.tight_layout(rect=(0, 0, 1, 0.98))
    else:
        fig.tight_layout(h_pad=0.6)
    os.makedirs(os.path.dirname(os.path.abspath(args.output)) or ".", exist_ok=True)
    fs.save(fig, args.output)
    print(f"wrote {args.output}  ({trace.count:,} sink tuples)")


if __name__ == "__main__":
    main()
