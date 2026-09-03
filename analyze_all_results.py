#!/usr/bin/env python3
"""
Produce a Markdown analysis report for one benchmark suite directory.

    python3 analyze_all_results.py <benchmark_results_dir> [--max-samples N]

Prints to stdout; run_all_queries.sh redirects it to ANALYSIS_REPORT.md.

Every number here is computed over the *whole* latency log. Two things the
report deliberately makes prominent, because their absence is what made the
previous reports misleading:

  * window coverage -- what fraction of the observation window actually
    produced sink output. A latency figure over 30% of the intended window is
    not a result about that window.
  * sink output rate -- queries differ enormously in selectivity, and output
    rate explains far more of the latency spread than operator complexity
    does. Reporting latency without it invites the wrong conclusion.
"""

import argparse
from pathlib import Path

from benchmark_analysis import (
    find_kafka_lag_csv,
    load_input_curve,
    load_suite,
    rate_series,
    short_label,
)


def fmt(value, digits=1):
    if value is None:
        return "n/a"
    return f"{value:,.{digits}f}"


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("results_dir")
    parser.add_argument("--max-samples", type=int, default=None)
    args = parser.parse_args()

    results_dir = Path(args.results_dir)
    runs = [r for r in load_suite(results_dir, max_samples=args.max_samples)
            if r.trace and r.trace.count > 0]

    print(f"# Benchmark analysis — {results_dir.name}\n")
    if not runs:
        print(f"No parseable latency logs found under `{results_dir}`.")
        return

    meta = runs[0].metadata
    print(f"- Queries analysed: **{len(runs)}**")
    if meta.get("git_commit"):
        dirty = " (working tree dirty)" if meta.get("git_dirty") else ""
        print(f"- Git commit: `{meta['git_commit'][:12]}`{dirty}")
    print(f"- Total latency samples: **{sum(r.trace.count for r in runs):,}**")
    print()

    # --- Validity ---------------------------------------------------------
    print("## Run validity\n")
    print("| Query | Requested | Wall clock | Variance | Output coverage | Samples | Malformed |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for run in runs:
        m = run.metadata
        # wall_clock_seconds is the current field (shared with the flink
        # harness); actual_duration_seconds is what pre-alignment runs wrote.
        actual = m.get("wall_clock_seconds") or m.get("actual_duration_seconds")
        variance = m.get("timing_variance_percent")
        # Suites predating run-metadata collection have no recorded window, so
        # coverage is unknown rather than 0% -- reporting it as 0% would flag
        # every one of them as a failure it cannot actually demonstrate.
        known_window = run.requested_seconds > 0
        if known_window:
            flag = "" if run.coverage_percent >= 90 else " ⚠"
            coverage = f"{fmt(run.trace.span_seconds, 0)}s ({fmt(run.coverage_percent, 0)}%){flag}"
            requested = f"{fmt(run.requested_seconds, 0)}s"
        else:
            coverage = f"{fmt(run.trace.span_seconds, 0)}s (window unknown)"
            requested = "n/a"
        print(
            f"| {short_label(run.name)} "
            f"| {requested} "
            f"| {fmt(actual, 0) + 's' if actual else 'n/a'} "
            f"| {fmt(variance, 1) + '%' if variance is not None else 'n/a'} "
            f"| {coverage} "
            f"| {run.trace.count:,} "
            f"| {run.trace.malformed_lines:,} |"
        )
    print()

    low = [r for r in runs if r.requested_seconds > 0 and r.coverage_percent < 90]
    unknown = [r for r in runs if r.requested_seconds <= 0]
    if unknown:
        names = ", ".join(short_label(r.name).split(" ")[0] for r in unknown)
        print(f"> **Note:** {names} predate run-metadata collection, so the requested "
              f"observation window is unknown and coverage cannot be computed.\n")
    if low:
        names = ", ".join(short_label(r.name).split(" ")[0] for r in low)
        print(f"> **⚠ Incomplete coverage:** {names} produced sink output for less than 90% "
              f"of the requested observation window. Latency statistics below describe only "
              f"the covered portion and are not comparable to a full-window run.\n")
    else:
        print("> All queries produced sink output across at least 90% of their observation "
              "window.\n")

    # --- Load accounting --------------------------------------------------
    # Reconciles what the generator was asked for against what Kafka actually
    # received, plus whether the pipeline finished draining. A run that lost
    # records or ended mid-drain is otherwise indistinguishable from a clean one.
    if any(r.metadata.get("datagen") for r in runs):
        print("## Load delivered\n")
        print("| Query | Expected | Produced | Shortfall | Drained | Final lag | Silent tail/period |")
        print("|---|---:|---:|---:|:--:|---:|---:|")
        for run in runs:
            dg = run.metadata.get("datagen") or {}
            expected = dg.get("expected_records")
            produced = dg.get("records_produced")
            if expected and produced:
                shortfall = f"{100.0 * (expected - produced) / expected:.2f}%"
            else:
                shortfall = "n/a"
            drained = run.metadata.get("drained")
            drained_mark = "✓" if drained is True else ("⚠" if drained is False else "?")
            print(
                f"| {short_label(run.name)} "
                f"| {fmt(expected, 0) if expected else 'n/a'} "
                f"| {fmt(produced, 0) if produced else 'n/a'} "
                f"| {shortfall} "
                f"| {drained_mark} "
                f"| {fmt(run.metadata.get('final_consumer_lag'), 0) if run.metadata.get('final_consumer_lag') is not None else 'n/a'} "
                f"| {fmt(dg.get('expected_silent_tail_seconds_per_period'), 0) if dg.get('expected_silent_tail_seconds_per_period') is not None else 'n/a'}s |"
            )
        print()
        # --- offered load reconstructed from the broker high watermark --------
        # Same method and same 10s window as the flink harness (the functions are
        # ported verbatim), so the two systems' input-rate figures are directly
        # comparable. Reported per query because each query is its own run with
        # its own generator pass.
        rows = []
        for run in runs:
            samples, na_rate = load_input_curve(find_kafka_lag_csv(run.path))
            if not samples:
                rows.append((run, None, None, None, None, na_rate))
                continue
            series = rate_series(samples, window_s=10)
            if not series:
                rows.append((run, None, None, None, None, na_rate))
                continue
            rates = [r for _, r in series]
            span = series[-1][0] - series[0][0]
            produced = samples[-1][1] - samples[0][1]
            dg = run.metadata.get("datagen") or {}
            design = None
            if dg.get("data_rate_per_period") and dg.get("period_ms"):
                design = dg["data_rate_per_period"] / (dg["period_ms"] / 1000.0)
            rows.append((run, max(rates), (produced / span if span else None), design, span, na_rate))

        if any(r[1] is not None for r in rows):
            print("## Offered load (from Kafka log_end_offset, 10s window)\n")
            print("| Query | Design mean/s | Measured mean/s | Peak/s | Peak/mean | Span | Lost polls |")
            print("|---|---:|---:|---:|---:|---:|---:|")
            for run, peak, mean, design, span, na_rate in rows:
                if peak is None:
                    print(f"| {short_label(run.name)} | n/a | n/a | n/a | n/a | n/a | n/a |")
                    continue
                ratio = f"{peak / design:.2f}x" if design else "n/a"
                print(
                    f"| {short_label(run.name)} "
                    f"| {fmt(design, 0) if design else 'n/a'} "
                    f"| {fmt(mean, 0) if mean else 'n/a'} "
                    f"| {fmt(peak, 0)} "
                    f"| {ratio} "
                    f"| {fmt(span, 0)}s "
                    f"| {fmt(100 * na_rate, 1) + '%' if na_rate is not None else 'n/a'} |"
                )
            print()
        else:
            print("## Offered load\n")
            print("> Not measurable for this suite: no Kafka broker in the data path "
                  "(the 3-worker union topology sets `kafka.enabled: false`, so the "
                  "generators feed the workers directly over TCP and no `log_end_offset` "
                  "exists). Load is known from the generator configuration and the "
                  "delivered totals above.\n")

        wrapped = [r for r in runs if (r.metadata.get("datagen") or {}).get("dataset_wrapped")]
        if wrapped:
            names = ", ".join(short_label(r.name).split(" ")[0] for r in wrapped)
            print(f"> **⚠ Dataset wrapped:** {names} generated more records than the CSV has rows. "
                  f"Event time jumps ~2 years backwards at the wrap, so every windowed query "
                  f"drops everything after that point.\n")
        undrained = [r for r in runs if r.metadata.get("drained") is False]
        if undrained:
            names = ", ".join(short_label(r.name).split(" ")[0] for r in undrained)
            print(f"> **⚠ Ended mid-drain:** {names} were still producing output when the drain "
                  f"budget ran out, so their latency tails are truncated.\n")

    # --- Latency ----------------------------------------------------------
    print("## Latency (ms)\n")
    print("| Query | Out/s | Min | p50 | Mean | p90 | p95 | p99 | p99.9 | Max | σ | p99/p50 |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for run in runs:
        s = run.trace.stats()
        print(
            f"| {short_label(run.name)} "
            f"| {fmt(s['throughput_per_s'], 0)} "
            f"| {fmt(s['min_ms'], 0)} | {fmt(s['median_ms'], 0)} | {fmt(s['mean_ms'], 0)} "
            f"| {fmt(s['p90_ms'], 0)} | {fmt(s['p95_ms'], 0)} | {fmt(s['p99_ms'], 0)} "
            f"| {fmt(s['p999_ms'], 0)} | {fmt(s['max_ms'], 0)} | {fmt(s['stdev_ms'], 0)} "
            f"| {fmt(s['tail_ratio_p99_median'], 1)}x |"
        )
    print()

    # --- Latency vs output rate ------------------------------------------
    print("## Latency against sink output rate\n")
    print("Queries are ordered by how many result tuples per second they push through the "
          "TCP sink. Read the latency column against that rate before attributing any "
          "difference to operator complexity.\n")
    print("| Query | Out/s | Mean latency | p99 latency |")
    print("|---|---:|---:|---:|")
    for run in sorted(runs, key=lambda r: r.trace.stats()["throughput_per_s"], reverse=True):
        s = run.trace.stats()
        print(f"| {short_label(run.name)} | {fmt(s['throughput_per_s'], 0)} "
              f"| {fmt(s['mean_ms'], 0)} ms | {fmt(s['p99_ms'], 0)} ms |")
    print()

    fastest = min(runs, key=lambda r: r.trace.stats()["mean_ms"])
    slowest = max(runs, key=lambda r: r.trace.stats()["mean_ms"])
    busiest = max(runs, key=lambda r: r.trace.stats()["throughput_per_s"])
    print(f"- Lowest mean latency: **{short_label(fastest.name)}** "
          f"({fmt(fastest.trace.stats()['mean_ms'], 0)} ms at "
          f"{fmt(fastest.trace.stats()['throughput_per_s'], 0)} tuples/s out)")
    print(f"- Highest mean latency: **{short_label(slowest.name)}** "
          f"({fmt(slowest.trace.stats()['mean_ms'], 0)} ms at "
          f"{fmt(slowest.trace.stats()['throughput_per_s'], 0)} tuples/s out)")
    print(f"- Highest sink output rate: **{short_label(busiest.name)}** "
          f"({fmt(busiest.trace.stats()['throughput_per_s'], 0)} tuples/s)")
    print()

    print("## Method\n")
    print("- Latency is field 0 of each rtracker line (sink timestamp minus generator "
          "timestamp, in ms); it is validated against the last two fields on every line.")
    print("- No latency ceiling is applied, so tail events are included rather than "
          "filtered out.")
    if args.max_samples:
        print(f"- Traces were stride-subsampled to at most {args.max_samples:,} samples each, "
              "spread evenly across the whole file.")
    else:
        print("- Every sample in every log was used.")


if __name__ == "__main__":
    main()
