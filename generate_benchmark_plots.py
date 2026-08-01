#!/usr/bin/env python3
"""
Cross-query comparison plots for one benchmark suite directory.

Usage:
    python3 generate_benchmark_plots.py <benchmark_results_dir> [--output-dir DIR]
                                        [--max-samples N]

Produces, in --output-dir (default: <results_dir>/plots):
    01_latency_over_time.png      latency vs time, one panel per query
    02_latency_distribution.png   box plot per query (log scale)
    03_percentile_comparison.png  p50/p95/p99 grouped bars, directly labelled
    04_latency_cdf.png            empirical CDF per query
    05_throughput_comparison.png  sink output rate per query
    06_window_coverage.png        how much of the observation window produced output
    07_statistics_table.png       the table view (also written as statistics.csv)

All latency values come from field 0 of the rtracker line, which is the only
field that is the latency; see benchmark_analysis.py for why that matters.
"""

import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from benchmark_analysis import (
    GRID,
    INK_PRIMARY,
    INK_SECONDARY,
    SERIES_COLORS,
    apply_plot_style,
    load_suite,
    short_label,
)

# Plots never need more than a few hundred thousand points; the full trace is
# still used for every statistic. Striding across the whole file keeps the
# sample representative of the entire run rather than of its first seconds.
PLOT_SAMPLE_CAP = 400_000


def color_for(index):
    return SERIES_COLORS[index % len(SERIES_COLORS)]


def plot_latency_over_time(runs, out_path):
    """Small multiples: one latency panel per query, shared time axis.

    This is the plot that makes coverage gaps visible. Overlaying five
    million-point series on one axis hides exactly the thing worth seeing.
    """
    n = len(runs)
    fig, axes = plt.subplots(n, 1, figsize=(13, 2.4 * n), sharex=True)
    if n == 1:
        axes = [axes]
    fig.patch.set_facecolor("#ffffff")

    window = max((r.requested_seconds for r in runs), default=0)

    for i, (ax, run) in enumerate(zip(axes, runs)):
        trace = run.trace
        t = trace.seconds_since_start()
        stride = max(1, t.size // PLOT_SAMPLE_CAP)
        ax.plot(t[::stride], trace.latency_ms[::stride], linewidth=0.6,
                color=color_for(i), alpha=0.85)
        apply_plot_style(ax, title=short_label(run.name), ylabel="Latency (ms)")
        if window:
            ax.set_xlim(0, window)
            if trace.span_seconds < window:
                ax.axvspan(trace.span_seconds, window, color=GRID, alpha=0.35, lw=0)
                ax.annotate(f"no output after {trace.span_seconds:.0f}s",
                            xy=(trace.span_seconds + window * 0.01, 0.82),
                            xycoords=("data", "axes fraction"),
                            fontsize=9, color=INK_SECONDARY)
    axes[-1].set_xlabel("Seconds since first sink output", color=INK_SECONDARY, fontsize=10)
    fig.suptitle("End-to-end latency over the observation window", x=0.005, ha="left",
                 fontsize=13, color=INK_PRIMARY)
    fig.tight_layout(rect=(0, 0, 1, 0.985))
    fig.savefig(out_path, dpi=150, facecolor="#ffffff")
    plt.close(fig)


def plot_distribution(runs, out_path):
    fig, ax = plt.subplots(figsize=(11, 5.5))
    fig.patch.set_facecolor("#ffffff")
    data = [r.trace.latency_ms for r in runs]
    labels = [short_label(r.name) for r in runs]
    # tick_labels replaced labels in Matplotlib 3.9; fall back for older installs.
    try:
        bp = ax.boxplot(data, tick_labels=labels, patch_artist=True, showfliers=False, widths=0.5)
    except TypeError:
        bp = ax.boxplot(data, labels=labels, patch_artist=True, showfliers=False, widths=0.5)
    for i, box in enumerate(bp["boxes"]):
        box.set(facecolor=color_for(i), alpha=0.75, edgecolor=color_for(i), linewidth=1.2)
    for element in ("whiskers", "caps"):
        for item in bp[element]:
            item.set(color=INK_SECONDARY, linewidth=1)
    for median in bp["medians"]:
        median.set(color=INK_PRIMARY, linewidth=2)
    ax.set_yscale("log")
    apply_plot_style(ax, title="Latency distribution by query (log scale, outliers hidden)",
                     ylabel="Latency (ms)")
    plt.setp(ax.get_xticklabels(), rotation=15, ha="right")
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, facecolor="#ffffff")
    plt.close(fig)


def plot_percentiles(runs, out_path):
    """Grouped bars with a direct label on every bar (relief rule)."""
    keys = [("median_ms", "p50"), ("p95_ms", "p95"), ("p99_ms", "p99")]
    fig, axes = plt.subplots(1, 3, figsize=(14, 5), sharey=True)
    fig.patch.set_facecolor("#ffffff")
    labels = [short_label(r.name).split(" ")[0] for r in runs]

    for ax, (key, title) in zip(axes, keys):
        values = [r.trace.stats().get(key, 0) for r in runs]
        bars = ax.bar(labels, values, color=[color_for(i) for i in range(len(runs))], width=0.62)
        for bar, value in zip(bars, values):
            ax.annotate(f"{value:,.0f}", xy=(bar.get_x() + bar.get_width() / 2, value),
                        xytext=(0, 4), textcoords="offset points", ha="center",
                        fontsize=9, color=INK_PRIMARY)
        apply_plot_style(ax, title=title, ylabel="Latency (ms)" if key == "median_ms" else "")
        ax.set_yscale("log")
    fig.suptitle("Latency percentiles by query", x=0.005, ha="left", fontsize=13,
                 color=INK_PRIMARY)
    fig.tight_layout(rect=(0, 0, 1, 0.96))
    fig.savefig(out_path, dpi=150, facecolor="#ffffff")
    plt.close(fig)


def plot_cdf(runs, out_path):
    fig, ax = plt.subplots(figsize=(11, 6))
    fig.patch.set_facecolor("#ffffff")
    for i, run in enumerate(runs):
        lat = np.sort(run.trace.latency_ms)
        stride = max(1, lat.size // 20_000)
        lat = lat[::stride]
        y = np.linspace(0, 100, lat.size)
        ax.plot(lat, y, color=color_for(i), linewidth=2, label=short_label(run.name))
    ax.set_xscale("log")
    ax.axhline(99, color=GRID, linewidth=1)
    ax.annotate("p99", xy=(ax.get_xlim()[0], 99), xytext=(4, 3), textcoords="offset points",
                fontsize=9, color=INK_SECONDARY)
    apply_plot_style(ax, title="Empirical latency CDF", xlabel="Latency (ms, log scale)",
                     ylabel="Percentile")
    ax.legend(frameon=False, fontsize=9, loc="lower right", labelcolor=INK_SECONDARY)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, facecolor="#ffffff")
    plt.close(fig)


def plot_throughput(runs, out_path):
    fig, ax = plt.subplots(figsize=(11, 5.5))
    fig.patch.set_facecolor("#ffffff")
    labels = [short_label(r.name).split(" ")[0] for r in runs]
    values = [r.trace.stats().get("throughput_per_s", 0) for r in runs]
    bars = ax.bar(labels, values, color=[color_for(i) for i in range(len(runs))], width=0.62)
    for bar, value in zip(bars, values):
        ax.annotate(f"{value:,.0f}/s", xy=(bar.get_x() + bar.get_width() / 2, value),
                    xytext=(0, 4), textcoords="offset points", ha="center",
                    fontsize=9, color=INK_PRIMARY)
    ax.set_yscale("log")
    apply_plot_style(ax, title="Sink output rate by query (selectivity, not capacity)",
                     ylabel="Result tuples per second")
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, facecolor="#ffffff")
    plt.close(fig)


def plot_coverage(runs, out_path):
    """How much of the requested observation window actually produced output.

    Skipped for suites that predate run-metadata collection: with no recorded
    window there is nothing to compare the covered span against.
    """
    if not any(r.requested_seconds > 0 for r in runs):
        return False
    fig, ax = plt.subplots(figsize=(11, 5))
    fig.patch.set_facecolor("#ffffff")
    labels = [short_label(r.name).split(" ")[0] for r in runs]
    covered = [r.trace.span_seconds for r in runs]
    requested = [r.requested_seconds for r in runs]
    y = np.arange(len(runs))

    ax.barh(y, requested, color=GRID, height=0.55, label="requested window")
    ax.barh(y, covered, color=[color_for(i) for i in range(len(runs))], height=0.55,
            label="produced sink output")
    for i, (c, r) in enumerate(zip(covered, requested)):
        pct = (100 * c / r) if r else 0
        ax.annotate(f"{c:.0f}s of {r:.0f}s ({pct:.0f}%)", xy=(max(c, r), i), xytext=(6, 0),
                    textcoords="offset points", va="center", fontsize=9, color=INK_PRIMARY)
    ax.set_yticks(y)
    ax.set_yticklabels(labels)
    ax.invert_yaxis()
    ax.set_xlim(0, max(requested + covered) * 1.25 if requested else None)
    apply_plot_style(ax, title="Observation window coverage", xlabel="Seconds")
    ax.legend(frameon=False, fontsize=9, loc="lower right", labelcolor=INK_SECONDARY)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, facecolor="#ffffff")
    plt.close(fig)
    return True


def table_query_label(run):
    """Short enough to fit the table's first column without being clipped."""
    label = short_label(run.name)
    return label if len(label) <= 26 else label[:25] + "…"


TABLE_COLUMNS = [
    ("Query", table_query_label),
    ("Samples", lambda r: f"{r.trace.stats().get('count', 0):,}"),
    ("Coverage", lambda r: f"{r.trace.span_seconds:.0f}s / {r.requested_seconds:.0f}s"),
    ("Out/s", lambda r: f"{r.trace.stats().get('throughput_per_s', 0):,.0f}"),
    ("Min", lambda r: f"{r.trace.stats().get('min_ms', 0):,.0f}"),
    ("p50", lambda r: f"{r.trace.stats().get('median_ms', 0):,.0f}"),
    ("Mean", lambda r: f"{r.trace.stats().get('mean_ms', 0):,.0f}"),
    ("p95", lambda r: f"{r.trace.stats().get('p95_ms', 0):,.0f}"),
    ("p99", lambda r: f"{r.trace.stats().get('p99_ms', 0):,.0f}"),
    ("Max", lambda r: f"{r.trace.stats().get('max_ms', 0):,.0f}"),
    ("σ", lambda r: f"{r.trace.stats().get('stdev_ms', 0):,.0f}"),
]


def plot_statistics_table(runs, out_path):
    header = [name for name, _ in TABLE_COLUMNS]
    rows = [[fn(run) for _, fn in TABLE_COLUMNS] for run in runs]

    fig, ax = plt.subplots(figsize=(16, 1.2 + 0.5 * len(rows)))
    fig.patch.set_facecolor("#ffffff")
    ax.axis("off")
    # The query column needs roughly three times the width of a numeric column;
    # with uniform widths the names were clipped off the left edge of the page.
    numeric = len(header) - 1
    name_share = 0.28
    col_widths = [name_share] + [(1.0 - name_share) / numeric] * numeric
    table = ax.table(cellText=rows, colLabels=header, cellLoc="right", loc="center",
                     colWidths=col_widths)
    table.auto_set_font_size(False)
    table.set_fontsize(9)
    table.scale(1, 1.6)
    for (row, col), cell in table.get_celld().items():
        cell.set_edgecolor(GRID)
        if col == 0:
            cell.set_text_props(ha="left")
            cell.PAD = 0.03
        if row == 0:
            cell.set_text_props(color=INK_PRIMARY, fontweight="bold")
            cell.set_facecolor("#f5f4ef")
        else:
            cell.set_text_props(color=INK_PRIMARY)
            if col == 0:
                cell.set_text_props(color=color_for(row - 1), fontweight="bold", ha="left")
    ax.set_title("Latency statistics (ms) — all samples, full run",
                 color=INK_PRIMARY, fontsize=12, loc="left", pad=16)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150, facecolor="#ffffff")
    plt.close(fig)


def write_statistics_csv(runs, out_path):
    with open(out_path, "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow([
            "query", "samples", "span_seconds", "requested_seconds", "coverage_percent",
            "throughput_per_s", "min_ms", "p50_ms", "mean_ms", "p90_ms", "p95_ms",
            "p99_ms", "p999_ms", "max_ms", "stdev_ms", "tail_ratio_p99_p50",
            "malformed_lines",
        ])
        for run in runs:
            s = run.trace.stats()
            writer.writerow([
                run.name, s.get("count", 0), f"{run.trace.span_seconds:.1f}",
                f"{run.requested_seconds:.0f}", f"{run.coverage_percent:.1f}",
                f"{s.get('throughput_per_s', 0):.1f}", f"{s.get('min_ms', 0):.1f}",
                f"{s.get('median_ms', 0):.1f}", f"{s.get('mean_ms', 0):.1f}",
                f"{s.get('p90_ms', 0):.1f}", f"{s.get('p95_ms', 0):.1f}",
                f"{s.get('p99_ms', 0):.1f}", f"{s.get('p999_ms', 0):.1f}",
                f"{s.get('max_ms', 0):.1f}", f"{s.get('stdev_ms', 0):.1f}",
                f"{s.get('tail_ratio_p99_median', 0):.1f}", s.get("malformed_lines", 0),
            ])


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("results_dir")
    parser.add_argument("--output-dir", default=None,
                        help="where to write the plots (default: <results_dir>/plots)")
    parser.add_argument("--max-samples", type=int, default=None,
                        help="stride-subsample each trace to at most N samples (default: use every sample)")
    args = parser.parse_args()

    results_dir = Path(args.results_dir)
    out_dir = Path(args.output_dir) if args.output_dir else results_dir / "plots"
    out_dir.mkdir(parents=True, exist_ok=True)

    runs = [r for r in load_suite(results_dir, max_samples=args.max_samples)
            if r.trace and r.trace.count > 0]
    if not runs:
        raise SystemExit(f"no parseable latency logs under {results_dir}")

    plot_latency_over_time(runs, out_dir / "01_latency_over_time.png")
    plot_distribution(runs, out_dir / "02_latency_distribution.png")
    plot_percentiles(runs, out_dir / "03_percentile_comparison.png")
    plot_cdf(runs, out_dir / "04_latency_cdf.png")
    plot_throughput(runs, out_dir / "05_throughput_comparison.png")
    wrote_coverage = plot_coverage(runs, out_dir / "06_window_coverage.png")
    plot_statistics_table(runs, out_dir / "07_statistics_table.png")
    write_statistics_csv(runs, out_dir / "statistics.csv")

    n = 7 if wrote_coverage else 6
    if not wrote_coverage:
        print("skipped 06_window_coverage.png: no requested window recorded for this suite")
    print(f"wrote {n} plots + statistics.csv to {out_dir}")


if __name__ == "__main__":
    main()
