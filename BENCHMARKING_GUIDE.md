# NebulaStream Benchmark Suite — Operational Guide

Runs the five SPS30 queries against NebulaStream on Minikube, with Kafka
(Strimzi, 8 partitions) between the load generator and the NES worker.

Pipeline: `datagen` Job → Kafka topic `bid` → `kafka-tcp-bridge` StatefulSet
(8 replicas, one per partition) → NES worker TCP sources → query → TCP sink →
`rtracker-nebula` → `latency_output.log`.

> **This harness is deliberately a mirror of `luftdaten-flink`.** Same flags,
> same window derivation, same preflights, same drain gate, same run-metadata
> field names, same suite manifest. The two systems are compared against each
> other, so anything that differs has to be a genuine NebulaStream/Flink
> difference rather than a harness difference. If you change something here,
> change it there too — or write down why it cannot be changed.

## Quick start

```bash
# Full suite; window derived from the datagen duration + drain margin
./run_all_queries.sh --config-name my_experiment

# Faster iteration
./run_all_queries.sh --sleep 180 --skip-build --config-name iteration_test

# NebulaStream-only baseline (scales the Flink operator to zero for the suite)
./run_all_queries.sh --isolate --config-name nes_isolated

# A subset
./run_all_queries.sh --queries Q1,Q3 --config-name spot_check

# Single query
./run.sh --query Q1AQIHazardLevelStatelessFilterSPS30.yaml

# Analyse a finished suite
python3 analyze_all_results.py benchmark_results/my_experiment_<timestamp>
python3 generate_benchmark_plots.py benchmark_results/my_experiment_<timestamp>
```

`run_all_queries.sh` refuses to start on a dirty working tree (pass
`--allow-dirty`; the diff is then stored as `uncommitted.diff` in the results).

### Flag parity with the Flink harness

| Flag | Effect |
|---|---|
| `--sleep N` | Fixed observation window instead of the derived one |
| `--skip-build` | Reuse the existing local images |
| `--config-name TAG` | Result-directory label; derived from the live config if omitted |
| `--isolate` | Scale the *other* system to zero for the suite |
| `--queries Q1,Q3` | Run a subset |
| `--allow-dirty` | Permit a dirty tree, recording the diff |

`run.sh` takes `--query FILE`, `--run-dir DIR`, `--skip-build`, `--skip-infra`.
`--skip-infra` skips the one-time cluster prerequisites; the suite sets it for
every query after the first, where they are invariants.

## The measurement window

This is the part that matters most, and it is identical to the Flink side.

1. The window length is **derived**: `datagen duration + DRAIN_MARGIN` (90s),
   unless `--sleep` overrides it.
2. The window **starts at the first record reaching Kafka**, not when the datagen
   Job is created. The generator loads the whole 3.8 GB CSV into memory before
   emitting anything and its own `duration` timer starts only after that, so
   anchoring at Job creation silently ate several seconds to minutes.
3. The run then waits on a **drain gate**: rtracker's `latency_output.log` must
   stop growing for `LOG_STABLE_SECONDS` (45s), up to `DRAIN_TIMEOUT` (240s).
   Consumer lag is *not* usable as the gate — it returns to zero during the
   generator's silent tail, which would stop the run halfway through.
4. `measured_window_seconds`, `drain_seconds` and `drained` all land in the run
   metadata, so a run that ended mid-drain is visible rather than silently
   truncated.

## Preflights

`run.sh` prints both before every run and records them in the metadata.

**Dataset wrap.** The generator walks the CSV circularly, and Q3/Q4/Q5 window on
the dataset's own `timestampParsed`. If `expected_records` exceeds
`DATASET_ROWS` (30,265,013) the CSV wraps, event time jumps ~2 years backwards,
and every windowed query drops everything after that point. The current config
produces 30,265,012 records — just under the boundary.

**Silent tail.** The burst pattern packs `fraction` of the records into the first
`distribution` share of the period, then places the rest at one record per
bucket immediately after, leaving the end of every period empty whenever
`distribution < fraction`:

```
silent fraction = 1 - distribution - (1 - fraction)
                = 1 - 0.3 - 0.3 = 0.4  →  120s of every 300s period
```

**This is the generator's own schedule, not truncation.** It is why a run
configured for 600s produces data for noticeably less. It is not "fixed", because
the generator is shared with the Flink side and changing it would invalidate the
comparison — it is predicted, printed, and recorded instead.

## Configuring the load

`k8s/NebulaDatagenConfig.yaml`'s `config.kafka.yaml` key is kept **identical** to
`luftdaten-flink/k8s/DatagenConfig.yaml`. Change both together or neither.

```yaml
data_rate: 15132506   # records per PERIOD -- not per second
period: 300000        # ms
duration: 600         # seconds
pattern:
  - type: burst
  - fraction: 0.7        # share of the period's records inside the burst
  - distribution: 0.3    # share of the period the burst occupies
```

`expected_records = data_rate * duration*1000/period`. `run.sh` deletes and
re-applies the ConfigMap on every run, so the repo file is what actually runs.
(Before 2026-07-30 it did not, and every recorded run used a stale in-cluster
ConfigMap that no repo file described.)

`chunk_size` is dead config in the shared generator. The `zipf` block is inert
while `pattern.type` is `burst`.

## Results layout

```
benchmark_results/<config>_<timestamp>/
├── SUITE_MANIFEST.md        what ran, on which commit, with which load
├── MANIFEST.sha256          checksum of every artifact
├── uncommitted.diff         only when --allow-dirty was used
└── <QUERY_NAME>/
    ├── latency_output.log.gz    gzipped after the measurement (~8x)
    ├── <timestamp>.csv          kafka lag + worker pod events timeline
    ├── resources_<timestamp>.csv  kubectl-top CPU/memory samples
    ├── datagen_<timestamp>.log  streamed while the generator runs
    ├── nebula-worker.log
    ├── pods_at_end.txt
    ├── run_metadata/run_<timestamp>.json
    ├── config_snapshot/         every YAML this run used, plus .env
    ├── latency_plot_<timestamp>.png
    ├── timeline_<QUERY_NAME>.png
    └── INCOMPLETE               present only if the query produced no data
```

A query that produced no latency data is marked `INCOMPLETE` and is skipped by
the analysis rather than being archived as if it had succeeded.

## Reading `latency_output.log`

Columns vary in width per query because the middle of each line is the query's
own projected payload, which contains commas. Only the ends are stable:

```
<latency_ms> , <payload …> , <event_ts_ms> , <sink_ts_ms>
   field 0                      field -2       field -1
```

**Latency is always field 0** — same as the Flink side. Use
`benchmark_analysis.parse_latency_log()` rather than writing another parser; the
two previous ad-hoc parsers both read a payload column and produced an entire
report's worth of wrong numbers. It handles `.gz` transparently.

## Validating a run

`analyze_all_results.py` prints two gates before any latency number:

- **Run validity** — requested vs measured window, output coverage, malformed
  line count. Coverage below 90% is flagged; those statistics describe a fraction
  of the window and are not comparable to a full-window run.
- **Load delivered** — `expected_records` vs `records_produced` (from Kafka end
  offsets), shortfall %, whether the run drained, final consumer lag, and the
  predicted silent tail. `run.sh` warns loudly on its own if the shortfall
  exceeds 1%.

## Troubleshooting

**Data ends well before the window.** Expected — see the silent-tail preflight.
Compare `measured_window_seconds` against the printed silent tail before treating
it as a fault.

**Windowed queries stop emitting mid-run.** Check `dataset_wrapped` in the run
metadata. A wrap makes every subsequent record late.

**Kafka lag rows are `NA`.** `kafka-consumer-groups.sh` boots a JVM inside the
broker pod per poll. Interval is 5s with a 20s ceiling; the old 2s/3s pair lost
roughly half of all samples, preferentially during bursts.

**Bridge replicas not becoming Ready.** Readiness is an `exec` probe on
`/tmp/kafka-tcp-bridge-ready`, touched after `consumer.assign()` and `listen()`.
It must not be a `tcpSocket` probe: the bridge serves one client and its accept
loop closes the previous connection, so every probe would tear down the live NES
data connection.

**Run interrupted.** `run.sh` traps `EXIT`/`INT`/`TERM` and stops the query, the
datagen Job and both polling loops before exiting.

## Script reference

| Script | Purpose | Flink counterpart |
|---|---|---|
| `run.sh` | single-query orchestrator | `run.sh` |
| `run_all_queries.sh` | suite orchestrator | `run_all_queries.sh` |
| `benchmark_analysis.py` | shared latency parser + statistics | (inline in each script) |
| `analyze_all_results.py` | Markdown report for a suite | `analyze_all_results.py` |
| `generate_benchmark_plots.py` | cross-query comparison plots | — |
| `plot_benchmark_timeline.py` | per-query latency + lag + CPU/memory | `plot_benchmark_timeline.py` |
| `latency-plotter.py` | full-resolution single-file latency plot | `latency-plotter.py` |
| `tidy_benchmark_results.py` | migrate legacy result directories | `tidy_benchmark_results.py` |
| `utils/timeline_logging.sh` | Kafka lag + worker pod events | same |
| `utils/resource_logging.sh` | CPU/memory sampling | same |

There is no NebulaStream equivalent of `utils/flink_metrics_logging.sh`: NES has
no operator, no autoscaler and no per-vertex parallelism to poll.
