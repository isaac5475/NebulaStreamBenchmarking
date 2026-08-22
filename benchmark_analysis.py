#!/usr/bin/env python3
"""
Shared parsing + statistics for rtracker latency logs and benchmark run
directories.

This module exists because the two analysis entry points (analyze_all_results.py
and generate_benchmark_plots.py) each carried their own copy of a latency
parser, and both copies read the wrong column.

rtracker line format
--------------------
Every line is CSV, but the number of columns differs per query because the
middle of the line is the query's own projected payload, which itself contains
commas. The stable positions are the ends:

    <latency_ms> , <payload fields...> , <event_ts_ms> , <sink_ts_ms>
    field 0                              field -2        field -1

    Q1:  927,54811,26.15,26.15,1785354382890,1785354383817
         ^ latency  ^ sensor_id, p1, p2       ^ event      ^ sink
    Q3:  1151,39.4,1785356410823,1785356411974
         ^ latency  ^ avg_p25

The previous parsers auto-detected "the first column that parses as a float in
range 0..10000" and landed on field 1 or 2 -- i.e. on sensor_id for Q1/Q2 and on
the PM2.5 average for Q3/Q4. Everything downstream of that ("mean latency
29.19 ms", the operator-complexity gradient, the tail ratios) was therefore a
statistic over air-quality readings, not over latency. Field 0 is the latency,
and it is always field 0; it also equals field[-1] - field[-2], which
`parse_latency_log` uses as a consistency check.
"""

from __future__ import annotations

import gzip
import json
import math
import re
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np

# Plausible range for a millisecond epoch timestamp (2001-09-09 .. 2286-11-20).
# Used to reject torn/partial lines rather than silently folding them into the
# time axis, which is what produced multi-thousand-year "spans" in ad-hoc awk
# checks over these files.
_TS_MIN = 1_000_000_000_000
_TS_MAX = 9_999_999_999_999

# Documented default categorical order, slots 1-5, light mode. Used unchanged
# and never cycled: Q1..Q5 keep the same hue in every plot in the suite.
SERIES_COLORS = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4"]
INK_PRIMARY = "#1a1a19"
INK_SECONDARY = "#5c5b55"
GRID = "#dcdbd4"
SURFACE = "#ffffff"


@dataclass
class LatencyTrace:
    """Parsed contents of one latency_output.log."""

    name: str
    latency_ms: np.ndarray
    event_ts_ms: np.ndarray
    sink_ts_ms: np.ndarray
    total_lines: int = 0
    malformed_lines: int = 0
    inconsistent_lines: int = 0

    @property
    def count(self) -> int:
        return int(self.latency_ms.size)

    @property
    def span_seconds(self) -> float:
        if self.sink_ts_ms.size == 0:
            return 0.0
        return float(self.sink_ts_ms.max() - self.sink_ts_ms.min()) / 1000.0

    @property
    def t0_ms(self) -> int:
        return int(self.sink_ts_ms.min()) if self.sink_ts_ms.size else 0

    def seconds_since_start(self) -> np.ndarray:
        """Sink timestamps as seconds since this trace's first output."""
        if self.sink_ts_ms.size == 0:
            return np.empty(0)
        return (self.sink_ts_ms - self.t0_ms) / 1000.0

    def stats(self) -> dict:
        if self.count == 0:
            return {}
        lat = self.latency_ms
        p = np.percentile(lat, [50, 90, 95, 99, 99.9])
        median = float(p[0])
        return {
            "count": self.count,
            "min_ms": float(lat.min()),
            "max_ms": float(lat.max()),
            "mean_ms": float(lat.mean()),
            "median_ms": median,
            "p90_ms": float(p[1]),
            "p95_ms": float(p[2]),
            "p99_ms": float(p[3]),
            "p999_ms": float(p[4]),
            "stdev_ms": float(lat.std(ddof=1)) if self.count > 1 else 0.0,
            "tail_ratio_p99_median": float(p[3] / median) if median > 0 else math.inf,
            "span_seconds": self.span_seconds,
            "throughput_per_s": self.count / self.span_seconds if self.span_seconds > 0 else 0.0,
            "malformed_lines": self.malformed_lines,
            "inconsistent_lines": self.inconsistent_lines,
        }


def parse_latency_log(path, name: str = "", max_samples: int | None = None,
                      max_latency_ms: float | None = None) -> LatencyTrace:
    """Parse an rtracker latency_output.log.

    Reads the whole file by default. `max_samples` takes an evenly-strided
    subsample *across the entire file* rather than truncating at the first N
    lines -- truncation is what limited every previous analysis to the opening
    ~2% of a run and made its stats unrepresentative of the run as a whole.

    `max_latency_ms` drops samples above a ceiling. It defaults to None (keep
    everything): the old hard-coded 10 s ceiling silently discarded exactly the
    tail-latency events a streaming benchmark is meant to measure.
    """
    path = Path(path)
    name = name or path.parent.name
    # run_all_queries.sh gzips the latency log once the measurement is over
    # (0.8-4 GB of text per query, ~8x compression), exactly as the flink
    # harness does, so every reader has to accept both forms.
    opener = gzip.open if path.name.endswith(".gz") else open

    latencies: list[float] = []
    events: list[int] = []
    sinks: list[int] = []
    total = 0
    malformed = 0
    inconsistent = 0

    with opener(path, "rt", errors="replace") as handle:
        for line in handle:
            total += 1
            parts = line.rstrip("\n").split(",")
            if len(parts) < 3:
                malformed += 1
                continue
            try:
                latency = float(parts[0])
                event_ts = int(parts[-2])
                sink_ts = int(parts[-1])
            except ValueError:
                malformed += 1
                continue

            if not (_TS_MIN < sink_ts < _TS_MAX and _TS_MIN < event_ts < _TS_MAX):
                malformed += 1
                continue
            if abs((sink_ts - event_ts) - latency) > 1:
                # rtracker computes column 0 as sink - event; a mismatch means
                # the line was interleaved by concurrent writers. Counted and
                # reported rather than dropped silently.
                inconsistent += 1
            if max_latency_ms is not None and latency > max_latency_ms:
                continue

            latencies.append(latency)
            events.append(event_ts)
            sinks.append(sink_ts)

    lat = np.asarray(latencies, dtype=np.float64)
    ev = np.asarray(events, dtype=np.int64)
    sk = np.asarray(sinks, dtype=np.int64)

    if max_samples is not None and lat.size > max_samples:
        stride = int(np.ceil(lat.size / max_samples))
        lat, ev, sk = lat[::stride], ev[::stride], sk[::stride]

    return LatencyTrace(
        name=name,
        latency_ms=lat,
        event_ts_ms=ev,
        sink_ts_ms=sk,
        total_lines=total,
        malformed_lines=malformed,
        inconsistent_lines=inconsistent,
    )


@dataclass
class QueryRun:
    """One query's directory inside a suite result directory."""

    name: str
    path: Path
    metadata: dict = field(default_factory=dict)
    trace: LatencyTrace | None = None

    @property
    def requested_seconds(self) -> float:
        """The observation window that was asked for.

        `observe_seconds_requested` is the current field name (shared with the
        flink harness); `requested_duration_seconds` is what the pre-alignment
        NES runs wrote.
        """
        for key in ("observe_seconds_requested", "requested_duration_seconds"):
            value = self.metadata.get(key)
            if value:
                return float(value)
        return 0.0

    @property
    def measured_window_seconds(self) -> float:
        """Wall-clock seconds from the first record at the sink to the end of drain."""
        return float(self.metadata.get("measured_window_seconds") or 0)

    @property
    def coverage_percent(self) -> float:
        if not self.trace or self.requested_seconds <= 0:
            return 0.0
        return 100.0 * self.trace.span_seconds / self.requested_seconds


def _load_json_lenient(path: Path) -> dict:
    """Parse a run-metadata JSON, repairing the one way run.sh used to break it.

    run.sh interpolated `timing_variance_percent` from `bc`, which is not
    installed on this host. The command substitution therefore expanded to
    nothing and every metadata file ever written came out as
    `"timing_variance_percent": ,` -- syntactically invalid, so every consumer
    silently fell back to "no metadata". run.sh now computes it with awk; this
    repair exists so the runs recorded before that fix are still readable.
    """
    text = path.read_text()
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    repaired = re.sub(r':\s*(,\s*\n)', r': null\1', text)
    try:
        return json.loads(repaired)
    except json.JSONDecodeError:
        return {}


def load_run_metadata(query_dir: Path) -> dict:
    """Read a query's run metadata, newest layout first.

    Current layout (matching luftdaten-flink): <query_dir>/run_metadata/run_<ts>.json.
    Then the interim single-file form, then the repo-root directory older suites
    wrote to.
    """
    own = sorted((query_dir / "run_metadata").glob("*.json")) \
        if (query_dir / "run_metadata").is_dir() else []
    if own:
        return _load_json_lenient(own[-1])

    direct = query_dir / "run_metadata.json"
    if direct.exists():
        return _load_json_lenient(direct)

    # Older suites wrote run_metadata/run_<timestamp>.json -- sometimes beside
    # the suite directory, more often at the repo root -- keyed only by the
    # query_file field inside. Later files win, so a re-run of the same query
    # resolves to its most recent metadata.
    search_dirs = [query_dir.parent / "run_metadata"]
    repo_root = Path(__file__).resolve().parent
    search_dirs.append(repo_root / "run_metadata")

    best = {}
    for search_dir in search_dirs:
        if not search_dir.is_dir():
            continue
        for candidate in sorted(search_dir.glob("*.json")):
            meta = _load_json_lenient(candidate)
            if Path(meta.get("query_file", "")).stem == query_dir.name:
                best = meta
    return best


def find_latency_log(query_dir: Path):
    """The run's latency log, gzipped or not (see parse_latency_log)."""
    for name in ("latency_output.log", "latency_output.log.gz"):
        candidate = query_dir / name
        if candidate.exists():
            return candidate
    return None


def discover_queries(results_dir) -> list[QueryRun]:
    """Return every query subdirectory of a suite result directory."""
    results_path = Path(results_dir)
    runs = []
    for child in sorted(results_path.iterdir()):
        if not child.is_dir() or child.name in {"plots", "run_metadata", "config_snapshot"}:
            continue
        # A directory the suite marked INCOMPLETE produced no usable data; it is
        # skipped here rather than silently reported as an empty result.
        if (child / "INCOMPLETE").exists():
            continue
        if find_latency_log(child) is None:
            continue
        runs.append(QueryRun(name=child.name, path=child, metadata=load_run_metadata(child)))
    return runs


def load_suite(results_dir, max_samples: int | None = None) -> list[QueryRun]:
    """Discover and parse every query in a suite result directory."""
    runs = discover_queries(results_dir)
    for run in runs:
        run.trace = parse_latency_log(
            find_latency_log(run.path), name=run.name, max_samples=max_samples
        )
    return runs


def parse_cpu_millicores(value) -> float:
    value = str(value).strip()
    if not value or value == "NA":
        return float("nan")
    if value.endswith("m"):
        return float(value[:-1])
    try:
        return float(value) * 1000.0
    except ValueError:
        return float("nan")


def parse_mem_mib(value) -> float:
    value = str(value).strip()
    if not value or value == "NA":
        return float("nan")
    try:
        if value.endswith("Gi"):
            return float(value[:-2]) * 1024.0
        if value.endswith("Mi"):
            return float(value[:-2])
        if value.endswith("Ki"):
            return float(value[:-2]) / 1024.0
        return float(value) / (1024.0 * 1024.0)
    except ValueError:
        return float("nan")


def find_resources_csv(query_dir: Path):
    """resources.csv is the current name; older runs used resources_<ts>.csv."""
    direct = query_dir / "resources.csv"
    if direct.exists():
        return direct
    candidates = sorted(query_dir.glob("resources_*.csv"))
    return candidates[-1] if candidates else None


def find_kafka_lag_csv(query_dir: Path):
    """kafka_lag.csv is the current name; older runs used <timestamp>.csv.

    Retained only for ARCHIVED runs: the current topology has no Kafka, so runs
    recorded after that change contain no lag series and nothing in the plotting
    path calls this any more.
    """
    direct = query_dir / "kafka_lag.csv"
    if direct.exists():
        return direct
    candidates = [p for p in sorted(query_dir.glob("*.csv"))
                  if not p.name.startswith("resources")]
    return candidates[-1] if candidates else None


def apply_plot_style(ax, title: str = "", xlabel: str = "", ylabel: str = ""):
    """Recessive grid and axes, text in ink tokens rather than series colors."""
    ax.set_facecolor(SURFACE)
    ax.grid(True, color=GRID, linewidth=0.8, alpha=0.9)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=INK_SECONDARY, labelsize=9)
    if title:
        ax.set_title(title, color=INK_PRIMARY, fontsize=12, pad=12, loc="left")
    if xlabel:
        ax.set_xlabel(xlabel, color=INK_SECONDARY, fontsize=10)
    if ylabel:
        ax.set_ylabel(ylabel, color=INK_SECONDARY, fontsize=10)


def short_label(name: str) -> str:
    """Q1AQIHazardLevelStatelessFilterSPS30 -> Q1 (AQIHazardLevelStatelessFilter)."""
    stem = name.replace("SPS30", "")
    if len(stem) > 2 and stem[0] == "Q" and stem[1].isdigit():
        return f"{stem[:2]} {stem[2:]}"
    return name
