#!/usr/bin/env python3
"""Publication figure of the generator's burst pattern over a whole run.

    python3 plot_burst_pattern.py burst_full.csv -o burst_pattern.pdf \
        --period 300 --duration 600 --fraction 0.7 --distribution 0.3

Input is patternTest_timeseries.py's CSV: `timestamp,count`, one row per
millisecond in which at least one tuple arrived at the generator's TCP port,
`count` being the number of tuples in that millisecond.

Deliberate choices, because this figure goes in a thesis:

  * The x axis is ELAPSED TIME from the first tuple, never a wall clock. A
    figure carrying "17:54" tells the reader nothing and dates the document.
  * The full run is drawn. The harness used to capture only period+30s, which
    for the standard 600s/300s config stopped at 330s -- one burst plus a stub
    of the second -- so archived pattern figures could not show the repetition
    that the whole burst design is about.
  * Rate is binned to 1s and drawn as a step, which is what the generator
    actually does (it emits into millisecond buckets); a smoothed line would
    invent a ramp between plateaus that does not exist.
  * Millisecond bins with no tuples are ZERO, not missing. The CSV omits them,
    so they are reindexed back in -- otherwise the silent stretches, which are
    the most important feature of this pattern, would be drawn as a straight
    line across the gap.
"""
import argparse
import os

import matplotlib

matplotlib.use("Agg")

# matplotlib defaults to Type 3 fonts in PDF output, which many thesis
# repositories and publishers reject outright, and whose text often cannot be
# selected or searched in the final document. 42 = TrueType.
matplotlib.rcParams["pdf.fonttype"] = 42
matplotlib.rcParams["ps.fonttype"] = 42
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

INK = "#0b0b0b"
INK_MUTED = "#52514e"
GRID = "#d8d7d2"
BURST_BAND = "#eef1f6"
SERIES = "#2a78d6"
REFERENCE = "#eb6834"


def load_rate(path, bin_seconds):
    df = pd.read_csv(path)
    if not {"timestamp", "count"}.issubset(df.columns):
        raise SystemExit(f"{path}: expected columns timestamp,count")
    df = df.dropna(subset=["timestamp", "count"])
    df["timestamp"] = pd.to_numeric(df["timestamp"], errors="coerce")
    df["count"] = pd.to_numeric(df["count"], errors="coerce")
    df = df.dropna()
    if df.empty:
        raise SystemExit(f"{path}: no usable rows")

    t0 = df["timestamp"].min()
    elapsed_s = (df["timestamp"] - t0) / 1000.0
    span = float(elapsed_s.max())

    # Sum into fixed bins, then reindex so empty bins read 0 rather than absent.
    edges = np.arange(0.0, span + bin_seconds, bin_seconds)
    idx = np.digitize(elapsed_s.to_numpy(), edges) - 1
    totals = np.zeros(len(edges), dtype=float)
    np.add.at(totals, np.clip(idx, 0, len(edges) - 1), df["count"].to_numpy())
    return edges, totals / bin_seconds, span, float(df["count"].sum())


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("csv", help="burst pattern CSV (timestamp,count)")
    ap.add_argument("-o", "--output", required=True, help="output file (.pdf or .png)")
    ap.add_argument("--bin-seconds", type=float, default=1.0)
    ap.add_argument("--period", type=float, default=None, help="burst cycle length, s")
    ap.add_argument("--duration", type=float, default=None, help="configured run length, s")
    ap.add_argument("--data-rate", type=float, default=None, help="records per period")
    ap.add_argument("--distribution", type=float, default=None,
                    help="share of the period the burst occupies (e.g. 0.3)")
    ap.add_argument("--width-pt", type=float, default=None,
                    help="LaTeX \\textwidth in TeX points (print it with \\the\\textwidth). "
                         "Renders the figure at exactly that width so \\includegraphics"
                         "[width=\\linewidth] scales by 1.0 and the fonts keep their nominal pt size.")
    ap.add_argument("--height-in", type=float, default=2.4,
                    help="figure height in inches, used with --width-pt")
    ap.add_argument("--title", default=None)
    args = ap.parse_args()

    edges, rate, span, total = load_rate(args.csv, args.bin_seconds)

    # 72.27 TeX points per inch (not 72 -- that is the PostScript point).
    if args.width_pt:
        figsize = (args.width_pt / 72.27, args.height_in)
    else:
        figsize = (9, 3.4)
    fig, ax = plt.subplots(figsize=figsize)
    fig.patch.set_facecolor("white")
    ax.set_facecolor("white")

    # Burst regions first, so the series is drawn over them.
    if args.period and args.distribution:
        burst_len = args.period * args.distribution
        n = int(np.ceil(span / args.period))
        for k in range(n):
            a = k * args.period
            b = min(a + burst_len, span)
            if a >= span:
                break
            ax.axvspan(a, b, color=BURST_BAND, zorder=0,
                       label="burst region" if k == 0 else None)
        # Period boundaries.
        for k in range(1, n):
            x = k * args.period
            if x < span:
                ax.axvline(x, color=INK_MUTED, linestyle=":", linewidth=1.0,
                           zorder=1, label="period boundary" if k == 1 else None)

    ax.step(edges, rate, where="post", color=SERIES, linewidth=1.3, zorder=3,
            label=f"produced ({args.bin_seconds:g}s bins)")

    if args.data_rate and args.period:
        mean = args.data_rate / args.period
        ax.axhline(mean, color=REFERENCE, linestyle="--", linewidth=1.2, zorder=2,
                   label=f"configured mean {mean:,.0f} rec/s")

    if args.duration:
        ax.set_xlim(0, max(args.duration, span))
    else:
        ax.set_xlim(0, span)
    # Headroom so the legend never sits on the burst peak, which is the one
    # value a reader takes off this figure.
    ax.set_ylim(0, float(rate.max()) * 1.28)

    # Minute ticks with second labels underneath, so the reader gets both the
    # shape (minutes) and the numbers the configuration is written in (seconds).
    top = ax.get_xlim()[1]
    ticks = np.arange(0, top + 60, 60)
    ax.set_xticks(ticks)
    ax.set_xticklabels([f"{int(t//60)}" for t in ticks])
    ax.set_xlabel("elapsed time (minutes)", color=INK_MUTED, fontsize=9)
    ax.set_ylabel("records / s", color=INK_MUTED, fontsize=9)

    ax.grid(True, color=GRID, linewidth=0.6, alpha=0.9)
    ax.set_axisbelow(True)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    for spine in ("left", "bottom"):
        ax.spines[spine].set_color(GRID)
    ax.tick_params(colors=INK_MUTED, labelsize=8)
    ax.yaxis.set_major_formatter(
        matplotlib.ticker.FuncFormatter(lambda v, _: f"{v/1000:,.0f}k" if v >= 1000 else f"{v:,.0f}")
    )

    if args.title:
        ax.set_title(args.title, color=INK, fontsize=10, loc="left", pad=6)
    ax.legend(fontsize=7.5, loc="upper right", frameon=False, labelcolor=INK_MUTED, ncol=2)

    fig.tight_layout()
    if args.width_pt:
        fig.savefig(args.output, dpi=300, facecolor=fig.get_facecolor())
    else:
        fig.savefig(args.output, dpi=300, bbox_inches="tight",
                    facecolor=fig.get_facecolor())
    print(f"wrote {args.output}  ({figsize[0]:.4f} x {figsize[1]:.4f} in)")
    print(f"  span {span:.0f}s, {total:,.0f} tuples, peak {rate.max():,.0f}/s, "
          f"mean over span {total/span:,.0f}/s")
    silent = float((rate == 0).sum()) * args.bin_seconds
    print(f"  silent time: {silent:.0f}s ({100*silent/span:.1f}% of the span)")


if __name__ == "__main__":
    main()
