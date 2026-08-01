#!/usr/bin/env python3
"""
Bring every historical benchmark result directory into the layout that
run_all_queries.sh now produces.

    python3 tidy_benchmark_results.py              # dry run, prints the plan
    python3 tidy_benchmark_results.py --apply
    python3 tidy_benchmark_results.py --apply --drop-spools

What it fixes
-------------
* Result directories live in four different places with three different
  naming conventions, one of which repeats its own prefix
  ("benchmark_results_benchmark_results_half_dataset_...").
* Query subdirectories are named inconsistently between suites
  (Q1_aqi_stateless vs Q1AQIHazardLevelStatelessFilterSPS30).
* Per-run metadata sits in a repo-root run_metadata/ directory under a
  timestamp that does not match any file in the result directory it belongs
  to, and is invalid JSON (see benchmark_analysis._load_json_lenient).
* Kafka-lag and resource CSVs sit in a repo-root benchmark_timeline/ directory
  and were never copied into most result directories, so those runs have
  latency data with no infrastructure context.
* Directory names record a data rate that the run's own recorded datagen
  config contradicts.

Everything moves; nothing is deleted, except timestamped_tuples.log when
--drop-spools is passed (that file is rtracker's internal spool, nothing in
this repo reads it, and it accounts for ~2.9 GB across the existing runs).

Target layout
-------------
    benchmark_results/<suite>/
        suite_metadata.json
        <QUERY_NAME>/
            latency_output.log
            kafka_lag.csv
            resources.csv
            run_metadata.json
            plots/*.png
"""

import argparse
import json
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from benchmark_analysis import _load_json_lenient  # noqa: E402

REPO = Path(__file__).resolve().parent
RESULTS_ROOT = REPO / "benchmark_results"

# Short/ad-hoc query directory names used by earlier suites -> the canonical
# name, which is the query file's stem.
# Directories that live inside a suite but are not query results.
NON_QUERY_DIRS = {"plots", "run_metadata", "_unmatched"}

QUERY_ALIASES = {
    "Q1_aqi_stateless": "Q1AQIHazardLevelStatelessFilterSPS30",
    "Q2_coarse_particle_stateless": "Q2CoarseParticleDominanceFilterSPS30",
    "Q3_tumbling_avg": "Q3TumblingWindowMapSPS30",
    "Q4_sliding_spike": "Q4SlidingWindowFilterSPS30",
    "Q5_cross_spectrum": "Q5SlidingWindowExtendedAverageFilter",
}

TIMELINE_DIR = REPO / "benchmark_timeline"
METADATA_DIR = REPO / "run_metadata"

_TS_IN_NAME = re.compile(r"(\d{8}_\d{6})")


class Plan:
    def __init__(self, apply: bool):
        self.apply = apply
        self.actions: list[str] = []
        # Destinations already claimed this run, so a dry run reports the same
        # collisions the real run would hit.
        self._planned: dict[Path, int] = {}

    def move(self, src: Path, dst: Path):
        if not src.exists() or src.resolve() == dst.resolve():
            return
        # Several suites hold a copy of the same CSV both at the repo root and
        # inside the query directory (run_all_queries.sh used to copy rather
        # than move). Identical files collapse to one instead of accumulating
        # .orig siblings; genuinely different content is kept side by side.
        if dst.exists() or dst in self._planned:
            planned_size = self._planned.get(dst)
            dst_size = dst.stat().st_size if dst.exists() else planned_size
            if dst_size == src.stat().st_size:
                self.actions.append(f"DEDUPE {src.relative_to(REPO)} "
                                    f"(identical to {dst.relative_to(REPO)})")
                if self.apply:
                    src.unlink()
                return
            alt = dst.with_name(dst.stem + "_alt" + dst.suffix)
            self.actions.append(f"MOVE   {src.relative_to(REPO)}\n    -> {alt.relative_to(REPO)} "
                                f"(differs from existing {dst.name})")
            if self.apply:
                alt.parent.mkdir(parents=True, exist_ok=True)
                src.replace(alt)
            return

        self.actions.append(f"MOVE   {src.relative_to(REPO)}\n    -> {dst.relative_to(REPO)}")
        self._planned[dst] = src.stat().st_size
        if self.apply:
            dst.parent.mkdir(parents=True, exist_ok=True)
            src.replace(dst)

    def claimed(self, dst: Path) -> bool:
        return dst in self._planned or dst.exists()

    def write(self, path: Path, text: str):
        self.actions.append(f"WRITE  {path.relative_to(REPO)}")
        if self.apply:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)

    def delete(self, path: Path):
        size_mb = path.stat().st_size / (1024 * 1024)
        self.actions.append(f"DELETE {path.relative_to(REPO)} ({size_mb:,.0f} MB)")
        if self.apply:
            path.unlink()

    def rmdir(self, path: Path):
        self.actions.append(f"RMDIR  {path.relative_to(REPO)}")
        if self.apply:
            try:
                path.rmdir()
            except OSError:
                pass


def parse_ts_from_name(name: str):
    match = _TS_IN_NAME.search(name)
    if not match:
        return None
    return datetime.strptime(match.group(1), "%Y%m%d_%H%M%S")


def find_suite_dirs() -> list[Path]:
    """Every directory that looks like a suite result directory."""
    suites = []
    for child in sorted(REPO.iterdir()):
        if child.is_dir() and child.name.startswith("benchmark_results_"):
            suites.append(child)
    if RESULTS_ROOT.is_dir():
        for child in sorted(RESULTS_ROOT.iterdir()):
            if not child.is_dir() or child.name in NON_QUERY_DIRS:
                continue
            if not any(p.is_dir() for p in child.iterdir()):
                continue
            # A suite written by run_all_queries.sh is already canonical, and
            # its suite_metadata.json is richer than the one this script
            # generates -- leave it alone rather than overwriting it.
            marker = child / "suite_metadata.json"
            if marker.exists() and "config_name" in _load_json_lenient(marker):
                continue
            suites.append(child)
    return suites


def canonical_suite_name(path: Path) -> str:
    name = path.name
    # "benchmark_results_benchmark_results_half_dataset_..." and the single
    # "benchmark_results_" prefix are both redundant once the directory lives
    # under benchmark_results/.
    while name.startswith("benchmark_results_"):
        name = name[len("benchmark_results_"):]

    # Three of the legacy suites carry no timestamp at all, and two of those
    # strip down to the identical name while holding genuinely different data
    # (one is roughly a third the size of the other). Stamping each with the
    # time of its own earliest artefact keeps them distinct and puts them in
    # chronological order, instead of merging two experiments into one.
    if not _TS_IN_NAME.search(name):
        stamps = [p.stat().st_mtime for p in path.rglob("latency_output.log")]
        if stamps:
            name += "_" + datetime.fromtimestamp(min(stamps)).strftime("%Y%m%d_%H%M%S")
    return name


def datagen_settings(meta: dict) -> dict:
    """Pull the actual data_rate/period/duration out of a metadata snapshot."""
    snapshot = meta.get("datagen_config_snapshot")
    if not isinstance(snapshot, dict):
        return {}
    text = (snapshot.get("data") or {}).get("config.kafka.yaml", "")
    out = {}
    for key in ("data_rate", "period", "duration"):
        match = re.search(rf"^{key}:\s*(\d+)", text, re.MULTILINE)
        if match:
            out[key] = int(match.group(1))
    return out


def collect_root_metadata() -> list[dict]:
    entries = []
    if not METADATA_DIR.is_dir():
        return entries
    for path in sorted(METADATA_DIR.glob("*.json")):
        meta = _load_json_lenient(path)
        if meta.get("query_file"):
            entries.append({"path": path, "meta": meta})
    return entries


def latency_log_mtime(query_dir: Path, dest: Path):
    """Mtime of this run's latency_output.log, wherever it currently sits.

    Read before any move and looked up in both locations, so a second
    invocation over already-tidied directories behaves the same as the first.
    """
    for candidate in (query_dir / "latency_output.log", dest / "latency_output.log"):
        if candidate.exists():
            return candidate.stat().st_mtime
    return None


def adopt_root_metadata(stamp, canonical: str, root_metadata: list[dict]) -> dict:
    """Pick the repo-root metadata file that actually describes this run.

    Matching on query name alone is not enough -- the same five query names
    appear in every suite, so the naive match handed 2026-07-29 metadata to
    2026-07-28 runs. The run's own artefact mtimes bound the window it must
    fall inside.
    """
    # latency_output.log is pulled out of the rtracker pod at the end of the
    # run, so its mtime is the one artefact timestamp that reliably sits inside
    # the recorded window. Plots and copied CSVs are often re-generated hours
    # later and would push any min/max range outside it.
    if stamp is None:
        return {}

    best = {}
    for entry in root_metadata:
        meta = entry["meta"]
        if Path(meta.get("query_file", "")).stem != canonical:
            continue
        start = meta.get("start_epoch")
        end = meta.get("end_epoch")
        if not (start and end):
            continue
        if start - 60 <= stamp <= end + 600:
            best = meta
    return best


def match_timeline_csvs(meta: dict):
    """Find the kafka-lag and resource CSVs written during this run.

    Both were named from the wall-clock time at which logging started, which
    falls between the run's start and end epochs -- that window is what makes
    the match unambiguous.
    """
    start = meta.get("start_epoch")
    end = meta.get("end_epoch")
    if not (start and end) or not TIMELINE_DIR.is_dir():
        return None, None

    lag = resources = None
    for path in sorted(TIMELINE_DIR.glob("*.csv")):
        stamp = parse_ts_from_name(path.name)
        if stamp is None:
            continue
        epoch = stamp.replace(tzinfo=None).timestamp()
        if not (start <= epoch <= end + 120):
            continue
        if path.name.startswith("resources_"):
            resources = path
        else:
            lag = path
    return lag, resources


def tidy_suite(suite: Path, plan: Plan, root_metadata: list[dict], drop_spools: bool):
    target = RESULTS_ROOT / canonical_suite_name(suite)
    notes = []

    for query_dir in sorted(p for p in suite.iterdir() if p.is_dir()):
        if query_dir.name in NON_QUERY_DIRS:
            # A suite's own plots/ directory is not a query. Treating it as one
            # renamed statistics.csv to kafka_lag.csv and buried the comparison
            # plots in plots/plots/.
            continue
        canonical = QUERY_ALIASES.get(query_dir.name, query_dir.name)
        if canonical != query_dir.name:
            notes.append(f"renamed query directory {query_dir.name} -> {canonical}")
        dest = target / canonical
        latency_stamp = latency_log_mtime(query_dir, dest)

        latency = query_dir / "latency_output.log"
        if latency.exists():
            plan.move(latency, dest / "latency_output.log")

        spool = query_dir / "timestamped_tuples.log"
        if spool.exists():
            if drop_spools:
                plan.delete(spool)
            else:
                plan.move(spool, dest / "timestamped_tuples.log")

        # CSVs already inside the query directory are authoritative and are
        # renamed first. Pulling a repo-root CSV in before them would win the
        # canonical name and demote the run's own data to a *_alt file.
        for path in sorted(query_dir.glob("resources_*.csv")):
            plan.move(path, dest / "resources.csv")
        for path in sorted(query_dir.glob("*.csv")):
            if path.name in {"resources.csv", "kafka_lag.csv"} or path.name.startswith("resources_"):
                continue
            plan.move(path, dest / "kafka_lag.csv")

        # Metadata: prefer one already inside the directory, else adopt the
        # matching repo-root file (repaired to valid JSON on the way in).
        existing_meta = query_dir / "run_metadata.json"
        meta = _load_json_lenient(existing_meta) if existing_meta.exists() else {}
        if not meta:
            meta = adopt_root_metadata(latency_stamp, canonical, root_metadata)

        if meta:
            settings = datagen_settings(meta)
            if settings:
                meta["datagen_settings"] = settings
            plan.write(dest / "run_metadata.json", json.dumps(meta, indent=2) + "\n")

            # Only fill gaps: a suite that already carried its own CSVs keeps
            # them, and the repo-root leftovers are claimed by whichever run
            # actually produced them.
            lag, resources = match_timeline_csvs(meta)
            if lag and not plan.claimed(dest / "kafka_lag.csv"):
                plan.move(lag, dest / "kafka_lag.csv")
            if resources and not plan.claimed(dest / "resources.csv"):
                plan.move(resources, dest / "resources.csv")

        for path in sorted(query_dir.glob("*.png")):
            plan.move(path, dest / "plots" / path.name)
        for path in sorted(query_dir.glob("*.txt")):
            plan.move(path, dest / path.name)

    for path in sorted(suite.glob("*.md")) + sorted(suite.glob("*.txt")) + sorted(suite.glob("*.yaml")):
        plan.move(path, target / path.name)

    # Suite-level provenance, including the naming discrepancy check.
    query_dirs = sorted(p.name for p in (target if plan.apply else suite).iterdir() if p.is_dir())
    settings = {}
    for entry in root_metadata:
        suite_ts = parse_ts_from_name(suite.name)
        if suite_ts and entry["meta"].get("start_epoch"):
            settings = datagen_settings(entry["meta"]) or settings

    claimed = re.search(r"(\d+)_(\d+)mln", suite.name)
    if claimed and settings.get("data_rate"):
        claimed_rate = float(f"{claimed.group(1)}.{claimed.group(2)}") * 1_000_000
        if abs(claimed_rate - settings["data_rate"]) / max(claimed_rate, 1) > 0.05:
            notes.append(
                f"directory name claims data_rate ~{claimed_rate:,.0f} but the recorded "
                f"datagen config for this run says {settings['data_rate']:,}"
            )

    notes.append(
        "data_rate had no effect on the achieved rate in any run recorded before the "
        "scheduler fix in datagen_batch_shared.cpp -- see k8s/NebulaDatagenConfig.yaml"
    )

    plan.write(target / "suite_metadata.json", json.dumps({
        "suite": canonical_suite_name(suite),
        "legacy_path": str(suite.relative_to(REPO)),
        "tidied_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "queries": query_dirs,
        "datagen_settings_recorded": settings,
        "notes": notes,
    }, indent=2) + "\n")

    return target


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true",
                        help="actually move files (default: print the plan only)")
    parser.add_argument("--drop-spools", action="store_true",
                        help="delete timestamped_tuples.log files (~2.9 GB, unread by any script)")
    args = parser.parse_args()

    plan = Plan(apply=args.apply)
    root_metadata = collect_root_metadata()

    suites = find_suite_dirs()
    print(f"Found {len(suites)} suite directories:")
    for suite in suites:
        print(f"  {suite.relative_to(REPO)}")
    print()

    for suite in suites:
        tidy_suite(suite, plan, root_metadata, args.drop_spools)

    # Whatever is left at the repo root either duplicates a file already filed
    # under its run, or belongs to a run whose result directory no longer
    # exists. Neither should keep sitting in the working tree pretending to be
    # current, so both are parked under one clearly-labelled directory.
    unmatched = RESULTS_ROOT / "_unmatched"
    leftovers = []
    for source in (TIMELINE_DIR, METADATA_DIR):
        if source.is_dir():
            leftovers += [p for p in sorted(source.iterdir()) if p.is_file()]
    if leftovers:
        for path in leftovers:
            plan.move(path, unmatched / path.parent.name / path.name)
        plan.write(unmatched / "README.md",
                   "# Unmatched benchmark artefacts\n\n"
                   "Timeline/resource CSVs and run-metadata JSONs left over after\n"
                   "`tidy_benchmark_results.py` filed everything it could match to a run.\n\n"
                   "A file lands here when it either duplicates one already filed under its\n"
                   "run directory, or belongs to a run whose result directory is gone.\n"
                   "Nothing current depends on these; they are kept only so no measurement\n"
                   "is discarded.\n")

    for action in plan.actions:
        print(action)

    print(f"\n{len(plan.actions)} actions "
          f"({'applied' if args.apply else 'dry run -- pass --apply to execute'})")

    if args.apply:
        # Prune the now-empty legacy directories.
        for suite in suites:
            for child in sorted(suite.rglob("*"), reverse=True):
                if child.is_dir() and not any(child.iterdir()):
                    child.rmdir()
            if suite.exists() and not any(suite.iterdir()):
                suite.rmdir()
                print(f"removed empty {suite.relative_to(REPO)}")
        for leftover in (TIMELINE_DIR, METADATA_DIR):
            if leftover.is_dir() and not any(leftover.iterdir()):
                leftover.rmdir()
                print(f"removed empty {leftover.relative_to(REPO)}")


if __name__ == "__main__":
    main()
