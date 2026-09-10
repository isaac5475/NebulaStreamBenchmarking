#!/bin/bash
# run_all_queries.sh - Benchmark orchestrator for all 5 SPS30 queries
#
# Mirrors luftdaten-flink/run_all_queries.sh: same flags, same derived label,
# same per-query result directories, same completion gate, same suite manifest
# with checksums. The NebulaStream and Flink suites are meant to be compared
# directly, so the harness around them is kept identical wherever the systems
# allow it.
#
# Usage:
#   ./run_all_queries.sh [--sleep SECONDS] [--skip-build] [--config-name TAG]
#                        [--isolate] [--queries Q1,Q3] [--allow-dirty]
#                        [--no-pattern]
#
# Examples:
#   ./run_all_queries.sh --config-name "half_15m1_nes"
#   ./run_all_queries.sh --sleep 180 --skip-build --config-name "iteration_test"
#   ./run_all_queries.sh --isolate --config-name "half_15m1_nes_isolated"
#
# --isolate is the mirror image of the flink harness's flag: there it scales the
# NebulaStream pods to zero, here it scales the Flink side to zero, so either
# system can be measured without the other resident in the same cluster.

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

CUSTOM_SLEEP=""
SKIP_BUILD=false
ISOLATE=false
ALLOW_DIRTY=false
NO_PATTERN=false
CONFIG_NAME=""
QUERY_FILTER=""
TIMESTAMP=$(date +%Y%m%d_%H%M%S)

while [[ $# -gt 0 ]]; do
    case "$1" in
        --sleep)        CUSTOM_SLEEP="$2"; shift 2 ;;
        --skip-build)   SKIP_BUILD=true; shift ;;
        --config-name)  CONFIG_NAME="$2"; shift 2 ;;
        --isolate)      ISOLATE=true; shift ;;
        --queries)      QUERY_FILTER="$2"; shift 2 ;;
        --allow-dirty)  ALLOW_DIRTY=true; shift ;;
        --no-pattern)   NO_PATTERN=true; shift ;;
        *)
            echo "Unknown option: $1"
            echo "Usage: ./run_all_queries.sh [--sleep SECONDS] [--skip-build] [--config-name TAG] [--isolate] [--queries Q1,Q3] [--allow-dirty]"
            exit 1 ;;
    esac
done

# A bare `source .env` overwrites anything the caller exported, and the caller
# then has no way to override a setting for one suite. run.sh guards
# SLEEP_SECONDS this way already; RESTART_WORKER_BETWEEN_QUERIES needed the same
# guard here, and did not have it. The symptom was silent and expensive:
#
#   RESTART_WORKER_BETWEEN_QUERIES=true ./run_all_queries.sh ...
#
# exported true, this line replaced it with .env's false, and run.sh then saw a
# non-empty "caller override" of false -- indistinguishable from the caller
# genuinely asking for false. The suite ran without restarting the workers,
# which is the exact defect the flag exists to prevent.
#
# Anything a caller may legitimately want to set per-suite belongs in this list.
_ENV_OVERRIDES=(RESTART_WORKER_BETWEEN_QUERIES)
for _v in "${_ENV_OVERRIDES[@]}"; do
    eval "_saved_$_v=\${$_v:-}"
done
source .env
for _v in "${_ENV_OVERRIDES[@]}"; do
    eval "_s=\$_saved_$_v"
    [ -n "$_s" ] && export "$_v=$_s"
done
unset _v _s

DATAGEN_CONFIG_YAML="$SCRIPT_DIR/k8s/NebulaDatagenConfig.yaml"

# ---------------------------------------------------------------------------
# Derive a self-describing default label from the configuration that will
# actually run, so a results directory can never claim a load it did not
# receive. (The archive contains directories called "quarter_dataset_7_57mln"
# that were measured at the HALF rate — a 2x error that took reconstructing
# Kafka offsets to catch.)
# ---------------------------------------------------------------------------
# Reads the config-1.yaml block. The ConfigMap holds one block per generator
# instance (config-1/2/3.yaml), all required to be identical apart from
# data_source.file, and run.sh fails the run if they ever diverge. Matching the
# old single "config.yaml:" key silently produced EMPTY values here, so the
# suite label and SUITE_MANIFEST.md recorded a load the run never received --
# exactly the provenance failure the label derivation exists to prevent.
dg() { awk -v key="$1" '
    /^  config-1\.yaml:/ {inblock=1; next}
    /^  [A-Za-z0-9._-]+\.yaml:/ {if (inblock) exit}
    inblock && $1 == key":" {gsub(/#.*/,"",$2); print $2+0; exit}
' "$DATAGEN_CONFIG_YAML"; }

DATA_RATE=$(dg data_rate)
PERIOD_MS=$(dg period)
DURATION=$(dg duration)

if [ -z "$CONFIG_NAME" ]; then
    CONFIG_NAME="nes_datarate_${DATA_RATE}_period_${PERIOD_MS}_duration_${DURATION}_tcp"
    echo "No --config-name given; derived from the live configuration: $CONFIG_NAME"
fi

GIT_COMMIT=$(git rev-parse HEAD 2>/dev/null || echo unknown)
GIT_DIRTY=$(test -n "$(git status --porcelain 2>/dev/null)" && echo true || echo false)
if [ "$GIT_DIRTY" = true ] && [ "$ALLOW_DIRTY" = false ]; then
    echo "ERROR: the working tree is dirty, so this suite would not be reproducible from git."
    echo "       Commit first, or pass --allow-dirty (the diff is then stored in the suite manifest)."
    echo
    git status --porcelain | head -20
    exit 1
fi

QUERIES=(
    "Q1AQIHazardLevelStatelessFilterSPS30"
    "Q2CoarseParticleDominanceFilterSPS30"
    "Q3TumblingWindowMapSPS30"
    "Q4SlidingWindowFilterSPS30"
    "Q5SlidingWindowExtendedAverageFilter"
)

if [ -n "$QUERY_FILTER" ]; then
    FILTERED=()
    IFS=',' read -ra WANTED <<< "$QUERY_FILTER"
    for entry in "${QUERIES[@]}"; do
        for want in "${WANTED[@]}"; do
            case "$entry" in "$want"*) FILTERED+=("$entry") ;; esac
        done
    done
    QUERIES=("${FILTERED[@]}")
    [ ${#QUERIES[@]} -eq 0 ] && { echo "ERROR: --queries '$QUERY_FILTER' matched nothing."; exit 1; }
fi

RESULTS_DIR="benchmark_results/${CONFIG_NAME}_${TIMESTAMP}"
[ -d "$RESULTS_DIR" ] && { echo "ERROR: $RESULTS_DIR already exists."; exit 1; }
mkdir -p "$RESULTS_DIR"

echo "============================================================"
echo "NebulaStream Benchmark Suite"
echo "============================================================"
echo "Label        : $CONFIG_NAME"
echo "Queries      : ${#QUERIES[@]}"
echo "Load         : data_rate=$DATA_RATE/period, period=${PERIOD_MS}ms, duration=${DURATION}s"
echo "Commit       : ${GIT_COMMIT:0:12} (dirty: $GIT_DIRTY)"
echo "Results      : $RESULTS_DIR"
[ -n "$CUSTOM_SLEEP" ] && echo "Window       : ${CUSTOM_SLEEP}s (overridden)" || echo "Window       : datagen duration + drain margin (derived by run.sh)"
echo "Isolate Flink: $ISOLATE"
echo ""

# ---------------------------------------------------------------------------
# Optional isolation of the Flink side, so a NebulaStream-only baseline is
# NebulaStream-only. Mirrors --isolate in the flink harness.
# ---------------------------------------------------------------------------
FLINK_RESTORE=()
if [ "$ISOLATE" = true ]; then
    echo "Scaling Flink-side workloads to zero for this suite..."
    # A leftover FlinkDeployment keeps its JobManager and TaskManager pods
    # running, and those compete for the same node. Scaling the operator alone
    # does NOT stop them -- it only stops the controller that manages them, so
    # the pods carry on. The 20260822 suite was measured that way and recorded
    # co_tenant_pods: 1. Delete the CR (the flink harness recreates it on its
    # next run, so nothing is lost) and wait for its pods to actually go.
    if kubectl get flinkdeployment luftdaten-job >/dev/null 2>&1; then
        echo "  A FlinkDeployment is present — deleting it so its pods do not compete."
        kubectl delete flinkdeployment luftdaten-job --ignore-not-found --timeout=120s || true
    fi
    for _ in $(seq 1 30); do
        LEFT=$(kubectl get pods --no-headers 2>/dev/null | grep -c '^luftdaten-job' || true)
        [ "${LEFT:-0}" -eq 0 ] && break
        echo "  waiting for $LEFT Flink pod(s) to terminate..."
        sleep 4
    done
    for res in deployment/flink-kubernetes-operator; do
        if kubectl get "$res" >/dev/null 2>&1; then
            REPLICAS=$(kubectl get "$res" -o jsonpath='{.spec.replicas}')
            FLINK_RESTORE+=("$res=$REPLICAS")
            kubectl scale "$res" --replicas=0
        fi
    done
    echo "  will restore: ${FLINK_RESTORE[*]:-nothing}"
    REMAINING=$(kubectl get pods --no-headers 2>/dev/null | grep -c '^luftdaten-job' || true)
    if [ "${REMAINING:-0}" -gt 0 ]; then
        echo "  WARNING: $REMAINING Flink pod(s) still running — this suite is NOT isolated."
    else
        echo "  Flink pods: none running."
    fi
fi

restore_isolation() {
    [ ${#FLINK_RESTORE[@]} -eq 0 ] && return 0
    echo "Restoring Flink-side replica counts..."
    for entry in "${FLINK_RESTORE[@]}"; do
        kubectl scale "${entry%%=*}" --replicas="${entry##*=}" || true
    done
}
trap restore_isolation EXIT

# ---------------------------------------------------------------------------
# Suite loop
# ---------------------------------------------------------------------------
QUERY_NUM=1
TOTAL_QUERIES=${#QUERIES[@]}
FIRST_JOB=true
SUITE_START=$(date +%s)
declare -a SUMMARY_LINES

for QUERY_NAME in "${QUERIES[@]}"; do
    QUERY_RESULT_DIR="$RESULTS_DIR/$QUERY_NAME"
    mkdir -p "$QUERY_RESULT_DIR"

    echo "------------------------------------------------------------"
    echo "[$(date +'%H:%M:%S')] Query $QUERY_NUM/$TOTAL_QUERIES: $QUERY_NAME"
    echo "------------------------------------------------------------"

    RUN_ARGS=(--query "${QUERY_NAME}.yaml" --run-dir "$QUERY_RESULT_DIR")
    if [ "$FIRST_JOB" = true ]; then
        # First query does the one-time work: image build/load (unless skipped)
        # and the cluster prerequisite checks.
        [ "$SKIP_BUILD" = true ] && RUN_ARGS+=(--skip-build)
        # The burst pattern (data_rate/period/duration/fraction/distribution)
        # is the same NebulaDatagenConfig for every query in the suite, so it
        # is captured once here rather than once per query, straight into the
        # suite root (not a per-query directory) since it describes the whole
        # suite's load, not any single query's run. Mirrors the flink harness.
        # The capture is NOT free any more. Under Kafka it read a TCP broadcast
        # nothing else consumed; now the worker reads that same stream, so the
        # capture adds a second client to the generator's SharedClientHub and
        # every batch is serialised and sent twice -- on instance
        # PATTERN_INSTANCE only, i.e. it introduces skew between the instances.
        # Default keeps the flink harness's behaviour; --no-pattern opts out for
        # suites whose throughput numbers matter.
        [ "$NO_PATTERN" = false ] && RUN_ARGS+=(--plot-pattern-out "$RESULTS_DIR/burst_pattern.png")
    else
        RUN_ARGS+=(--skip-build --skip-infra)
    fi

    QUERY_START=$(date +%s)
    if [ -n "$CUSTOM_SLEEP" ]; then
        SLEEP_SECONDS="$CUSTOM_SLEEP" "$SCRIPT_DIR/run.sh" "${RUN_ARGS[@]}" || {
            echo "!! $QUERY_NAME FAILED — continuing with the rest of the suite."
            SUMMARY_LINES+=("$QUERY_NAME FAILED")
            QUERY_NUM=$((QUERY_NUM + 1)); FIRST_JOB=false; continue
        }
    else
        # Unset SLEEP_SECONDS so run.sh derives the window from the datagen
        # duration instead of a hardcoded number that has to be kept in sync.
        env -u SLEEP_SECONDS "$SCRIPT_DIR/run.sh" "${RUN_ARGS[@]}" || {
            echo "!! $QUERY_NAME FAILED — continuing with the rest of the suite."
            SUMMARY_LINES+=("$QUERY_NAME FAILED")
            QUERY_NUM=$((QUERY_NUM + 1)); FIRST_JOB=false; continue
        }
    fi
    QUERY_SECONDS=$(( $(date +%s) - QUERY_START ))
    FIRST_JOB=false

    # --- completion gate -----------------------------------------------------
    LATENCY_LOG="$QUERY_RESULT_DIR/latency_output.log"
    if [ ! -s "$LATENCY_LOG" ]; then
        echo "!! $QUERY_NAME produced no latency data — marking the directory INCOMPLETE."
        touch "$QUERY_RESULT_DIR/INCOMPLETE"
        SUMMARY_LINES+=("$QUERY_NAME INCOMPLETE (no latency data) ${QUERY_SECONDS}s")
        QUERY_NUM=$((QUERY_NUM + 1))
        continue
    fi

    LINES=$(wc -l < "$LATENCY_LOG")
    SPAN=$(awk -F',' 'NR==1{f=$NF} {l=$NF} END{printf "%.0f", (l-f)/1000}' "$LATENCY_LOG")

    # --- per-query timeline plot --------------------------------------------
    PY=venv/bin/python3; [ -x "$PY" ] || PY=python3
    "$PY" plot_benchmark_timeline.py "$QUERY_RESULT_DIR" \
        -o "$QUERY_RESULT_DIR/timeline_${QUERY_NAME}.png" \
        --title "$QUERY_NAME — $CONFIG_NAME" >/dev/null 2>&1 \
        || echo "  (timeline plot failed for $QUERY_NAME)"

    # --- archive the big log -------------------------------------------------
    # 0.8-4 GB of text per query compresses ~8x. Done after the measurement, so
    # it costs nothing that matters, and every analysis script reads .gz.
    if command -v gzip >/dev/null 2>&1; then
        gzip -f "$LATENCY_LOG"
        echo "  latency log gzipped ($(du -h "${LATENCY_LOG}.gz" | cut -f1))"
    fi

    SUMMARY_LINES+=("$QUERY_NAME ok ${QUERY_SECONDS}s lines=${LINES} data_span=${SPAN}s")
    echo "✓ $QUERY_NAME: ${LINES} latency rows spanning ${SPAN}s, cycle ${QUERY_SECONDS}s"
    QUERY_NUM=$((QUERY_NUM + 1))
done

SUITE_SECONDS=$(( $(date +%s) - SUITE_START ))

# ---------------------------------------------------------------------------
# Suite manifest: what ran, on what, with checksums.
# ---------------------------------------------------------------------------
MANIFEST="$RESULTS_DIR/SUITE_MANIFEST.md"
{
    echo "# Benchmark suite: $CONFIG_NAME"
    echo
    echo "- system: nebulastream"
    echo "- started: $(date -u -d "@$SUITE_START" +"%Y-%m-%dT%H:%M:%SZ")"
    echo "- wall clock: ${SUITE_SECONDS}s"
    echo "- git commit: $GIT_COMMIT (dirty: $GIT_DIRTY)"
    echo "- datagen: data_rate=$DATA_RATE per ${PERIOD_MS}ms period, duration=${DURATION}s"
    echo "- Flink isolated: $ISOLATE"
    echo "- host: $(hostname)"
    [ -s "$RESULTS_DIR/burst_pattern.png" ] && echo "- burst pattern: burst_pattern.png (same load pattern for every query above)"
    echo
    echo "## Queries"
    echo
    for line in "${SUMMARY_LINES[@]}"; do echo "- $line"; done
    echo
    echo "## Analysis"
    echo
    echo '```'
    echo "python3 analyze_all_results.py $RESULTS_DIR"
    echo '```'
} > "$MANIFEST"

if [ "$GIT_DIRTY" = true ]; then
    git diff > "$RESULTS_DIR/uncommitted.diff" 2>/dev/null || true
fi

# Checksums: the one artifact that would have caught the 92%-NUL latency log.
( cd "$RESULTS_DIR" && find . -type f ! -name MANIFEST.sha256 -exec sha256sum {} + > MANIFEST.sha256 )

echo ""
echo "============================================================"
echo "Suite finished in ${SUITE_SECONDS}s"
echo "Results:  $RESULTS_DIR"
echo "Manifest: $MANIFEST"
echo "Analyse:  python3 analyze_all_results.py $RESULTS_DIR"
echo "============================================================"
