#!/bin/bash
# run_all_jobs.sh
#
# Runs all 5 NES benchmark queries sequentially, each as a clean, isolated
# run.sh invocation. Modeled on luftdaten-flink/run_all_jobs.sh -- the main
# difference is that there's no shared manifest field (like Flink's
# spec.job.entryClass) to patch between iterations: which query runs is
# selected purely by which file is passed to run.sh.
#
# Usage:
#   ./run_all_jobs.sh [run_label] [--skip-build|-s]
#
# run_label names the results folder for this whole run, e.g.:
#   ./run_all_jobs.sh all_dataset_bursty_period_10min_data_rate_30mln_kafka_8p
# -> results under benchmark_results/benchmark_results_<run_label>/
#
# If omitted, falls back to benchmark_results_<timestamp>/.
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# queryfile:label pairs -- labels match luftdaten-flink/run_all_jobs.sh's
# JOBS array verbatim so results directories are directly comparable across
# the two projects for the "same" query.
QUERIES=(
    "Q1AQIHazardLevelStatelessFilterSPS30.yaml:Q1_aqi_stateless"
    "Q2CoarseParticleDominanceFilterSPS30.yaml:Q2_coarse_particle_stateless"
    "Q3TumblingWindowMapSPS30.yaml:Q3_tumbling_avg"
    "Q4SlidingWindowFilterSPS30.yaml:Q4_sliding_spike"
    "Q5SlidingWindowExtendedAverageFilter.yaml:Q5_cross_spectrum"
)

ALL_RESULTS_DIR="benchmark_results"

SKIP_BUILD=false
RUN_LABEL=""
for arg in "$@"; do
    case "$arg" in
        --skip-build|-s)
            SKIP_BUILD=true
            ;;
        *)
            RUN_LABEL="$arg"
            ;;
    esac
done

if [ -n "$RUN_LABEL" ]; then
    # Tolerate a label that already includes the prefix (e.g. copied from an
    # existing benchmark_results_* directory name) instead of doubling it up.
    RESULTS_ROOT="benchmark_results_${RUN_LABEL#benchmark_results_}"
else
    RESULTS_ROOT="benchmark_results_$(date +%Y%m%d_%H%M%S)"
fi

mkdir -p "$ALL_RESULTS_DIR"

RESULTS_ROOT="$ALL_RESULTS_DIR/$RESULTS_ROOT"

if [ -d "$RESULTS_ROOT" ]; then
    echo "ERROR: $RESULTS_ROOT already exists — pick a different label or remove it first."
    exit 1
fi
mkdir -p "$RESULTS_ROOT"

FIRST_JOB=true
for entry in "${QUERIES[@]}"; do
    QUERY_FILE="${entry%%:*}"
    LABEL="${entry##*:}"

    echo "=============================================="
    echo " Running query: $LABEL"
    echo " query file:    $QUERY_FILE"
    echo "=============================================="

    # Marker file for the `find -newer` sweep below -- there's no shared
    # manifest to use as a timestamp reference the way flink uses
    # FLINK_DEPLOYMENT_YAML, so touch a dedicated one immediately before
    # each iteration instead.
    MARKER_FILE="/tmp/nes-run-marker.$$"
    touch "$MARKER_FILE"

    # run.sh does the full cycle: (re)deploy the query, reset Kafka/bridge,
    # start datagen, wait, log the timeline, collect rtracker results, stop
    # the query. It flocks itself, so running it sequentially here is safe
    # -- this call blocks until done.
    #
    # Build the images fully on the first query only -- none of the 3 local
    # images (nebula-datagen, nebula-rtracker, kafka-tcp-bridge) differ
    # between query iterations, only which YAML gets submitted changes. If
    # --skip-build/-s was passed to run_all_jobs.sh itself, skip it even for
    # the first query too.
    #
    # Likewise, only reset the Kafka topic + restart the bridge StatefulSet
    # on the first query -- that reset takes ~6-8 minutes (8 replicas cycle
    # sequentially) and is skipped on later iterations to keep the series
    # moving, trading cross-query topic isolation for iteration speed.
    if [ "$FIRST_JOB" = true ] && [ "$SKIP_BUILD" = false ]; then
        "$SCRIPT_DIR/run.sh" "$QUERY_FILE"
    elif [ "$FIRST_JOB" = true ]; then
        "$SCRIPT_DIR/run.sh" "$QUERY_FILE" --skip-build
    else
        "$SCRIPT_DIR/run.sh" "$QUERY_FILE" --skip-build --skip-rollout
    fi
    FIRST_JOB=false

    # Move this query's output (timeline CSVs, resource CSVs, latency logs,
    # plots) into a labeled subfolder so the next query's run.sh doesn't
    # overwrite it -- run.sh always writes to benchmark_timeline/,
    # latency-logs/ and plots/ using only a timestamp, with no query label
    # of its own.
    JOB_DIR="$RESULTS_ROOT/$LABEL"
    mkdir -p "$JOB_DIR"

    # Grab only files newer than when this iteration started, so we don't
    # accidentally sweep up a previous query's leftovers.
    find benchmark_timeline -maxdepth 1 -type f -newer "$MARKER_FILE" -exec mv {} "$JOB_DIR/" \; 2>/dev/null || true
    [ -f latency-logs/latency_output.log ] && cp latency-logs/latency_output.log "$JOB_DIR/latency_output.log"
    find plots -maxdepth 1 -type f -newer "$MARKER_FILE" -exec mv {} "$JOB_DIR/" \; 2>/dev/null || true

    rm -f "$MARKER_FILE"

    echo "Finished $LABEL. Results saved under: $JOB_DIR"
    echo ""
done

echo "=============================================="
echo "All 5 queries completed."
echo "Results: $RESULTS_ROOT/"
echo "=============================================="
