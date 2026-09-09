#!/bin/bash
set -e

# run.sh — single-query NebulaStream benchmark orchestrator.
#
# Deliberately mirrors luftdaten-flink/run.sh section for section: same
# argument names, same measurement window derivation, same preflights, same
# drain gate, same run-metadata schema, same config snapshot. The two systems
# are compared against each other, so anything that differs here has to be a
# genuine NebulaStream/Flink difference rather than a harness difference.
#
# What is genuinely different, and why:
#   * There is no operator/CRD layer. A query is submitted with `nes-cli start`
#     against a long-lived nebula-worker Deployment, so the "wait for RUNNING"
#     step is replaced by parsing the returned query id.
#   * Kafka is not consumed by the engine directly. A kafka-tcp-bridge
#     StatefulSet (one replica per partition) re-serves the topic as TCP
#     sources, so each replica runs its own consumer group
#     ("kafka-tcp-bridge-partition-N") instead of Flink's single
#     "luftdaten-benchmark" group. consumer_lag() aggregates across them.
#   * The bridge has to be restarted whenever the topic is recreated, because
#     its consumer.assign() runs once at startup.
#   * There is no autoscaler and no per-vertex parallelism, so there is no
#     equivalent of utils/flink_metrics_logging.sh.
#
# Usage:
#   ./run.sh [--query FILE] [--skip-build|-s] [--skip-infra] [--run-dir DIR]
#            [--plot-pattern-out FILE]

# See luftdaten-flink/run.sh for why flock is used instead of a PID file
# (PID reuse on a long-uptime host). Distinct lockfile path so the two
# projects' run.sh scripts don't block each other.
LOCKFILE="/tmp/nes-run.lock"
exec 200>"$LOCKFILE"
if ! flock -n 200; then
    echo "ERROR: another instance of run.sh is already running."
    echo "Check for it with: ps aux | grep run.sh"
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"
source "$SCRIPT_DIR/utils/progress_bar.sh"
source "$SCRIPT_DIR/utils/timeline_logging.sh"
source "$SCRIPT_DIR/utils/resource_logging.sh"

# ---------------------------------------------------------------------------
# Arguments (same set as the flink harness, plus --query: flink selects its job
# by rewriting entryClass in FlinkDeployment.yaml, NES needs the file name).
# ---------------------------------------------------------------------------
SKIP_BUILD=false
SKIP_INFRA=false
# Declared up front so the EXIT trap can iterate them even if the run dies
# before submission.
QUERY_IDS=()
QUERY_FILES_REMOTE=()
RUN_DIR=""
QUERY_FILE=""
# Multi-query mode: --query may be repeated. One --query behaves exactly as
# before (QUERY_FILE stays set, every single-query code path is untouched);
# two or more switch on the concurrent path, where each query gets its own
# bridge set and its own rtracker (see utils/make_multiquery.py for why they
# cannot be shared).
QUERY_FILES=()
PLOT_PATTERN_OUT=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --skip-build|-s)     SKIP_BUILD=true; shift ;;
        --skip-infra)        SKIP_INFRA=true; shift ;;
        --run-dir)           RUN_DIR="$2"; shift 2 ;;
        --query)             QUERY_FILES+=("$2"); shift 2 ;;
        --plot-pattern-out)  PLOT_PATTERN_OUT="$2"; shift 2 ;;
        -*) echo "Unknown option: $1"; echo "Usage: ./run.sh [--query FILE] [--skip-build] [--skip-infra] [--run-dir DIR] [--plot-pattern-out FILE]"; exit 1 ;;
        *)  QUERY_FILES+=("$1"); shift ;;
    esac
done

[ ${#QUERY_FILES[@]} -eq 0 ] && { echo "ERROR: no query given. Usage: ./run.sh --query <file-under-queries/> [--query ...]"; exit 1; }
for q in "${QUERY_FILES[@]}"; do
    [ -f "$SCRIPT_DIR/queries/$q" ] || { echo "ERROR: queries/$q not found."; exit 1; }
done
MULTI=false
[ ${#QUERY_FILES[@]} -gt 1 ] && MULTI=true
# QUERY_FILE / QUERY_NAME stay meaningful in both modes: single-query paths use
# them unchanged, and in multi-query mode the first query names the run so the
# result directory and metadata have a stable identity.
QUERY_FILE="${QUERY_FILES[0]}"
QUERY_NAME="${QUERY_FILE%.yaml}"
if [ "$MULTI" = true ]; then
    QUERY_NAMES=()
    QUERY_SLUGS=()
    for q in "${QUERY_FILES[@]}"; do
        n="${q%.yaml}"
        QUERY_NAMES+=("$n")
        # q3 from Q3TumblingWindowMapSPS30 — the slug make_multiquery.py used
        # for this query's bridge set, rtracker and latency log.
        QUERY_SLUGS+=("$(echo "$n" | grep -oE '^Q[0-9]+' | tr 'A-Z' 'a-z')")
    done
    QUERY_NAME="multiquery_$(IFS=_; echo "${QUERY_SLUGS[*]}")"
    echo "Multi-query mode: ${#QUERY_FILES[@]} concurrent queries -> $QUERY_NAME"
fi

# .env holds plain assignments, so sourcing it would overwrite anything the
# caller exported. run_all_queries.sh passes SLEEP_SECONDS through the
# environment (and unsets it when the window should be derived), so the
# caller's value has to win. The flink harness gets away with a bare `source`
# only because its .env does not define SLEEP_SECONDS.
_SLEEP_OVERRIDE="${SLEEP_SECONDS:-}"
_RESTART_OVERRIDE="${RESTART_WORKER_BETWEEN_QUERIES:-}"
source ./.env
[ -n "$_SLEEP_OVERRIDE" ] && SLEEP_SECONDS="$_SLEEP_OVERRIDE" || unset SLEEP_SECONDS
[ -n "$_RESTART_OVERRIDE" ] && RESTART_WORKER_BETWEEN_QUERIES="$_RESTART_OVERRIDE"

TIMESTAMP=$(date +%Y%m%d_%H%M%S)

if [ -n "$RUN_DIR" ]; then
    mkdir -p "$RUN_DIR"
    BENCHMARK_TIMELINE_DIR="$RUN_DIR"
    PLOTS_DIR="$RUN_DIR"
    LATENCY_DIR="$RUN_DIR"
else
    BENCHMARK_TIMELINE_DIR="benchmark_timeline"
    PLOTS_DIR="plots"
    LATENCY_DIR="latency-logs"
    mkdir -p "$BENCHMARK_TIMELINE_DIR" "$PLOTS_DIR" "$LATENCY_DIR"
fi
export BENCHMARK_TIMELINE_DIR

# Config used by utils/timeline_logging.sh
# "bid-nebula", not "bid": luftdaten-flink uses "bid" for the same purpose in
# the same cluster, and running both harnesses around the same time raced
# each other's topic delete+recreate. See k8s/KafkaTopic.yaml.
KAFKA_TOPIC="bid-nebula"
KAFKA_BROKER_POD="my-cluster-dual-role-0"
KAFKA_NAMESPACE="kafka"
KAFKA_POLL_INTERVAL=${KAFKA_POLL_INTERVAL:-5}
# Was 3s, which is SHORTER than a `kafka-consumer-groups.sh --describe` (it
# starts a JVM inside the broker pod on every poll). Roughly half of all lag
# samples in the archived NES runs came back empty and were written as NA, and
# the polls failed preferentially while the broker was busy — i.e. exactly
# during the bursts — so peak lag was systematically under-sampled.
KAFKA_EXEC_TIMEOUT=${KAFKA_EXEC_TIMEOUT:-20}
WORKER_POD_LABEL="app=nebula-worker"
BRIDGE_GROUP_PREFIX="kafka-tcp-bridge-partition-"

DATAGEN_CONFIG_YAML="k8s/NebulaDatagenConfig.yaml"
DATAGEN_JOB_YAML="k8s/NebulaDatagenJob.yaml"

# ---------------------------------------------------------------------------
# Helpers
#
# `bc` is NOT installed on this host — piping the timing-variance calculation
# through it silently produced an empty value and therefore INVALID metadata
# JSON (`"...": ,`) in every run recorded before this. All arithmetic goes
# through awk, which is always present.
# ---------------------------------------------------------------------------
fdiv() { awk -v a="$1" -v b="$2" -v s="${3:-2}" 'BEGIN{ if (b+0==0) print "null"; else printf "%.*f", s, a/b }'; }
now_epoch_ms() { date +%s%3N; }
iso_now() { date -u +"%Y-%m-%dT%H:%M:%S.%3NZ"; }

# Sum of the topic's latest offsets across all partitions = total records ever
# produced into it (the topic is recreated empty for every run, so this is the
# authoritative count of what the load generator actually delivered).
topic_end_offsets() {
    timeout -k 2 15 kubectl exec "$KAFKA_BROKER_POD" -n "$KAFKA_NAMESPACE" -- \
        bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$KAFKA_TOPIC" 2>/dev/null \
        | awk -F':' '{s+=$3} END{print s+0}'
}

# Total consumer lag across partitions. Flink has one consumer group; here each
# bridge replica owns one partition under its own group id, so the sum is taken
# over every group matching the bridge's naming convention.
consumer_lag() {
    timeout -k 2 20 kubectl exec "$KAFKA_BROKER_POD" -n "$KAFKA_NAMESPACE" -- \
        bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
        --describe --all-groups 2>/dev/null \
        | awk -v pre="$BRIDGE_GROUP_PREFIX" \
            'index($1, pre)==1 && $3 ~ /^[0-9]+$/ && $6 ~ /^[0-9]+$/ {s+=$6; n++} END{print (n?s+0:"NA")}'
}

# ---------------------------------------------------------------------------
# Read the datagen schedule out of the ConfigMap so the harness can align its
# measurement window with the load it is actually about to generate, instead of
# a hardcoded SLEEP_SECONDS that has to be kept in sync by hand.
# ---------------------------------------------------------------------------
dg() { awk -v key="$1" '
    /config\.kafka\.yaml:/ {inblock=1; next}
    /^  [a-z._]+\.yaml:/  {if (inblock) exit}
    inblock && $1 == key":" {gsub(/#.*/,"",$2); print $2+0; exit}
' "$DATAGEN_CONFIG_YAML"; }

DATAGEN_DURATION=$(dg duration)
DATAGEN_PERIOD_MS=$(dg period)
DATAGEN_DATA_RATE=$(dg data_rate)
DATAGEN_FRACTION=$(awk '/config\.kafka\.yaml:/{b=1} b && /fraction:/{gsub(/#.*/,"",$3); print $3+0; exit}' "$DATAGEN_CONFIG_YAML")
DATAGEN_DISTRIBUTION=$(awk '/config\.kafka\.yaml:/{b=1} b && /distribution:/{gsub(/#.*/,"",$3); print $3+0; exit}' "$DATAGEN_CONFIG_YAML")

: "${DATAGEN_DURATION:=600}"
: "${DATAGEN_PERIOD_MS:=300000}"
: "${DATAGEN_DATA_RATE:=0}"

# Drain margin: how long to keep observing after the generator stops, so the
# backlog-drain tail (the most interesting part of a bursty run) is captured.
DRAIN_MARGIN=${DRAIN_MARGIN:-90}

# The measurement window starts when the FIRST record hits Kafka, not when the
# datagen Job object is created. SLEEP_SECONDS is still honoured if set, so
# existing invocations keep working, but the default is derived.
OBSERVE_SECONDS=${SLEEP_SECONDS:-$((DATAGEN_DURATION + DRAIN_MARGIN))}

echo "============================================================"
echo "Query: $QUERY_NAME"
echo "Datagen schedule (from $DATAGEN_CONFIG_YAML):"
echo "  data_rate     : $DATAGEN_DATA_RATE records per period"
echo "  period        : $DATAGEN_PERIOD_MS ms"
echo "  duration      : ${DATAGEN_DURATION}s"
echo "  fraction      : $DATAGEN_FRACTION (share of records inside the burst)"
echo "  distribution  : $DATAGEN_DISTRIBUTION (share of the period the burst occupies)"
echo "  observe window: ${OBSERVE_SECONDS}s from first record (drain margin ${DRAIN_MARGIN}s)"
echo "============================================================"

# --- Preflight 1: dataset wrap ------------------------------------------------
# The generator walks the CSV circularly (idx = (idx+1) % dataset.size()), and
# Q3/Q4/Q5 window on the dataset's own timestampParsed column. If it wraps,
# event time jumps ~2 years BACKWARDS mid-run and every record after the wrap is
# late, so the windowed queries silently drop it and stop emitting. The number of
# records emitted must therefore stay below the dataset row count.
DATASET_ROWS=${DATASET_ROWS:-30265013}   # /home/docker/dataset/data.csv on the minikube node
EXPECTED_RECORDS=$(awk -v r="$DATAGEN_DATA_RATE" -v d="$DATAGEN_DURATION" -v p="$DATAGEN_PERIOD_MS" \
    'BEGIN{ printf "%d", r * (d * 1000.0 / p) }')
echo "Preflight: expected records this run = $EXPECTED_RECORDS (dataset has $DATASET_ROWS rows)"
if [ "$EXPECTED_RECORDS" -gt "$DATASET_ROWS" ]; then
    echo "  !! WARNING: the generator will WRAP the dataset ($EXPECTED_RECORDS > $DATASET_ROWS)."
    echo "  !! Event time jumps backwards on wrap -> windowed queries (Q3/Q4/Q5) will drop"
    echo "  !! everything after that point and their latency logs will end early."
fi

# --- Preflight 2: silent tail -------------------------------------------------
# The burst pattern packs `fraction` of the records into the first
# `distribution` share of the period, then places the REST at exactly one record
# per bucket immediately after — leaving the end of every period with no records
# at all whenever distribution < fraction. That silent tail is why stored runs
# cover well under their configured duration: it is not truncation, it is the
# generator's own schedule.
if [ -n "$DATAGEN_FRACTION" ] && [ -n "$DATAGEN_DISTRIBUTION" ]; then
    SILENT_FRACTION=$(awk -v f="$DATAGEN_FRACTION" -v d="$DATAGEN_DISTRIBUTION" \
        'BEGIN{ s = 1 - d - (1 - f); if (s < 0) s = 0; printf "%.3f", s }')
    SILENT_SECONDS=$(awk -v s="$SILENT_FRACTION" -v p="$DATAGEN_PERIOD_MS" 'BEGIN{printf "%.0f", s*p/1000}')
    echo "Preflight: expected silent tail = ${SILENT_SECONDS}s at the end of every ${DATAGEN_PERIOD_MS}ms period"
    echo "           (i.e. $(awk -v s="$SILENT_FRACTION" 'BEGIN{printf "%.0f", s*100}')% of each period generates no"
    echo "           records at all, so the last record of this run lands well before the window closes)."
fi

RUN_START_TIME=$(iso_now)
RUN_START_EPOCH=$(date +%s)
echo "Run started at: $RUN_START_TIME (epoch: $RUN_START_EPOCH)"

# Anything that ends this script after the query has been submitted — Ctrl+C, a
# dropped SSH session, or set -e firing on any kubectl call — would otherwise
# leave the NES query running, the datagen Job producing into the topic, and the
# polling subshells alive, so the next query in the suite would run against a
# cluster still executing the previous one.
cleanup() {
    local rc=$?
    trap - EXIT INT TERM
    [ "$rc" -eq 0 ] || echo "run.sh exiting with status $rc — tearing down..."
    stop_timeline_logging >/dev/null 2>&1 || true
    stop_resource_logging >/dev/null 2>&1 || true
    [ -n "${DATAGEN_LOG_PID:-}" ] && kill "$DATAGEN_LOG_PID" 2>/dev/null
    for pid in ${PATTERN_PLOT_PID:-} ${PATTERN_PORTFWD_PID:-}; do
        kill "$pid" 2>/dev/null || true
    done
    # Every registered query, not just the first: a leftover query keeps
    # consuming from its bridge set and would corrupt the next run.
    for idx in "${!QUERY_IDS[@]}"; do
        [ -n "${QUERY_IDS[$idx]:-}" ] || continue
        kubectl exec deploy/nebula-cli -- nes-cli \
            -t "${QUERY_FILES_REMOTE[$idx]}" stop "${QUERY_IDS[$idx]}" >/dev/null 2>&1 || true
    done
    kubectl delete job nebula-datagen-run --ignore-not-found >/dev/null 2>&1 || true
    exit "$rc"
}
trap cleanup EXIT INT TERM

# ---------------------------------------------------------------------------
# One-time cluster prerequisites
# ---------------------------------------------------------------------------
if [ "$SKIP_INFRA" = true ]; then
    echo "Skipping cluster prerequisite checks (--skip-infra)."
else
    echo "Checking Minikube status..."
    if minikube status >/dev/null 2>&1; then
        echo "Minikube already running."
    else
        echo "Starting Minikube"
        minikube start --driver=docker --cpus=12 --memory=12g
    fi

    echo "Checking metrics-server (required for resource usage logging)..."
    if ! minikube addons list 2>/dev/null | grep -q "metrics-server.*enabled"; then
        echo "Enabling metrics-server..."
        minikube addons enable metrics-server
        echo "Waiting a moment for metrics-server to start reporting..."
        sleep 15
    fi

    # NebulaWorkerDeployment/NebulaCLIDeployment mount /home/docker/{queries,
    # output,state}/ as hostPaths on the Minikube node — nothing copies
    # queries/*.yaml there on its own, so nes-cli would fail with "Topology file
    # specified with -t does not exist". Each `minikube cp` is a separate ssh
    # round-trip, so they run concurrently.
    echo "Syncing queries/ onto the Minikube node..."
    minikube ssh -- "sudo mkdir -p /home/docker/queries /home/docker/output /home/docker/state /home/docker/latency-logs && sudo chmod -R 0777 /home/docker/queries /home/docker/output /home/docker/state /home/docker/latency-logs"
    for f in "$SCRIPT_DIR"/queries/*.yaml; do
        minikube cp "$f" "/home/docker/queries/$(basename "$f")" &
    done
    wait
    # The concurrent variants live in a subdirectory and are referenced as
    # /catalog/multiquery/<Q>.yaml, so they need the same sync.
    if [ -d "$SCRIPT_DIR/queries/multiquery" ]; then
        minikube ssh -- "sudo mkdir -p /home/docker/queries/multiquery && sudo chmod -R 0777 /home/docker/queries/multiquery"
        for f in "$SCRIPT_DIR"/queries/multiquery/*.yaml; do
            [ -e "$f" ] || continue
            minikube cp "$f" "/home/docker/queries/multiquery/$(basename "$f")" &
        done
        wait
    fi

    echo "Checking Kafka (Strimzi)..."
    kubectl get namespace kafka >/dev/null 2>&1 || kubectl create namespace kafka

    if ! kubectl get crd kafkas.kafka.strimzi.io >/dev/null 2>&1; then
        echo "Installing Strimzi operator..."
        kubectl apply --server-side -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka
        kubectl wait --for=condition=Available --timeout=300s -n kafka deploy/strimzi-cluster-operator
        rm -rf ~/.kube/cache/discovery/
    else
        echo "Strimzi CRDs already installed."
        kubectl wait --for=condition=Available --timeout=120s -n kafka deploy/strimzi-cluster-operator 2>/dev/null || true
    fi

    kubectl apply -f k8s/KafkaCluster.yaml
    echo "Waiting for Kafka cluster to be ready..."
    kubectl wait kafka/my-cluster --for=condition=Ready --timeout=600s -n kafka

    # The python venv is a per-suite invariant too; creating it and running pip
    # for every single query cost ~10-20s each time for no benefit.
    if [ ! -x venv/bin/python3 ] || ! venv/bin/python3 -c "import matplotlib, pandas" 2>/dev/null; then
        echo "Preparing python venv..."
        python3 -m venv venv
        venv/bin/pip install -q -r requirements.txt
    else
        echo "python venv already prepared."
    fi
fi

if [ "$SKIP_BUILD" = true ]; then
    echo "Skipping image build/load (--skip-build)."
else
    # The three images share no layers and no build context, so building and
    # loading them serially just adds their durations together.
    echo "Building images"
    (cd infra/latency-tracker && DOCKER_BUILDKIT=0 docker build -t nebula-rtracker:local .) &
    PID_RTRACKER=$!
    (cd infra/datagen_parallel && DOCKER_BUILDKIT=0 docker build -t nebula-datagen:local -f docker/Dockerfile .) &
    PID_DATAGEN=$!
    (cd bridge && DOCKER_BUILDKIT=0 docker build -t kafka-tcp-bridge:local .) &
    PID_BRIDGE=$!
    BUILD_FAILED=false
    for p in "$PID_RTRACKER" "$PID_DATAGEN" "$PID_BRIDGE"; do
        wait "$p" || BUILD_FAILED=true
    done
    [ "$BUILD_FAILED" = true ] && { echo "ERROR: at least one docker build failed."; exit 1; }

    minikube image load nebula-rtracker:local &
    minikube image load nebula-datagen:local &
    minikube image load kafka-tcp-bridge:local &
    wait
fi

# ---------------------------------------------------------------------------
# Per-query preparation.
#
# Applied unconditionally, not behind an existence guard: with the guards in
# place, edits to the manifests never reached a cluster that already had the
# objects, so a probe or resource limit added to the YAML appeared to be in
# effect while the cluster kept running the original spec.
#
# rtracker restart and the topic/bridge reset are mutually independent, so they
# run concurrently instead of end-to-end (mirrors the flink harness).
# ---------------------------------------------------------------------------
echo "Deploying infrastructure..."
# Service must exist before the Deployment or the worker crashes on a DNS
# lookup of its own name (see README.md's Notes section).
kubectl apply -f k8s/NebulaWorkerService.yaml
kubectl apply -f k8s/NebulaWorkerDeployment.yaml
kubectl apply -f k8s/NebulaCLIDeployment.yaml
if [ "$MULTI" = true ]; then
    # One bridge set and one rtracker per query. A bridge serves exactly one TCP
    # client, so concurrent queries cannot share a set; one rtracker log cannot
    # be split back into per-query latency. Generated by utils/make_multiquery.py.
    for sl in "${QUERY_SLUGS[@]}"; do
        kubectl apply -f "k8s/multiquery/KafkaTcpBridge-${sl}.yaml"
        kubectl apply -f "k8s/multiquery/RtrackerNebula-${sl}.yaml"
    done
else
    kubectl apply -f k8s/KafkaTcpBridgeService.yaml
    kubectl apply -f k8s/KafkaTcpBridge.yaml
fi
kubectl delete configmap/rtracker-config --ignore-not-found
kubectl delete configmap/nebula-datagen-config --ignore-not-found
kubectl apply -f k8s/NebulaDatagenConfig.yaml
# Idempotent; only actually needed on a freshly (re)created cluster, but
# --plot-pattern-out depends on it existing, so it is applied unconditionally
# rather than adding a first-run-only special case (mirrors luftdaten-flink).
kubectl apply -f k8s/NebulaDatagenService.yaml
if [ "$MULTI" = false ]; then
    kubectl apply -f k8s/RtrackerNebulaConfig.yaml
    kubectl apply -f k8s/RtrackerNebulaDeployment.yaml
    kubectl apply -f k8s/RtrackerNebulaService.yaml
fi

kubectl rollout status deployment/nebula-worker --timeout=180s
kubectl rollout status deployment/nebula-cli --timeout=120s
# Default TRUE. A suite runs its queries back to back against one long-lived
# Deployment, so without this the same worker process serves every query and
# each one inherits the previous query's heap. That is not a hypothetical: in
# benchmark_results/datarate_..._20260827_224839 one pod
# (nebula-worker-564559f5c6-gl94p) served Q1, Q2, Q5 and Q3 in sequence. Q1
# started on a fresh process at 159 Mi and grew to 1,078; Q2, Q5 and Q3 then
# *started* at 950, 869 and 875 Mi. Their memory figures are mostly Q1's
# residue, and the suite's 329% memory spread measures run order rather than
# anything about the queries. Only Q1 and Q4 -- the two that happened to get a
# fresh pod -- were attributable at all.
#
# rtracker below has always been restarted per query for exactly this reason
# (a stale latency log); the worker carries far more state and was the one left
# opt-in. CPU is a rate and does not accumulate, so only memory was corrupted,
# which is why this survived several suites unnoticed.
if [ "${RESTART_WORKER_BETWEEN_QUERIES:-true}" = "true" ]; then
    kubectl rollout restart deployment/nebula-worker
    kubectl rollout status deployment/nebula-worker --timeout=180s
else
    echo
    echo "  !! RESTART_WORKER_BETWEEN_QUERIES=false — the worker is NOT being restarted."
    echo "     Every query after the first inherits the previous query's heap, so"
    echo "     per-query memory in this suite will not be attributable. Set it to true"
    echo "     unless you are deliberately measuring carry-over."
    echo
fi

# Each query's rtracker is restarted so its latency log starts empty. In
# multi-query mode there is no shared rtracker-nebula deployment to restart --
# only the per-query ones -- and targeting the shared name failed the run
# before the first query was even submitted.
(
    if [ "$MULTI" = true ]; then
        for sl in "${QUERY_SLUGS[@]}"; do
            kubectl rollout restart "deployment/rtracker-nebula-${sl}"
        done
        for sl in "${QUERY_SLUGS[@]}"; do
            kubectl rollout status "deployment/rtracker-nebula-${sl}" --timeout=180s
        done
    else
        kubectl rollout restart deployment/rtracker-nebula
        kubectl rollout status deployment/rtracker-nebula --timeout=180s
    fi
) > /tmp/nes-rtracker-restart.log 2>&1 &
RTRACKER_PID=$!

(
    # Fresh topic per run so no records survive from the previous query.
    # --timeout: the delete blocks on the Strimzi topic-operator finalizer, so
    # without it a wedged entity-operator hangs the whole suite indefinitely.
    kubectl delete kafkatopic "$KAFKA_TOPIC" -n kafka --ignore-not-found --timeout=120s
    kubectl apply -f k8s/KafkaTopic.yaml
    kubectl wait kafkatopic/"$KAFKA_TOPIC" -n kafka --for=condition=Ready --timeout=120s

    # The bridge's consumer.assign() runs once at process startup and does not
    # survive the topic being deleted and recreated underneath it, so every
    # replica has to re-subscribe. Deleting all pods at once (rather than
    # `rollout restart`) is what makes this ~30s instead of ~6-8 minutes: a
    # StatefulSet RollingUpdate walks pods strictly one at a time, and
    # podManagementPolicy: Parallel does NOT change that — it governs creation
    # and scaling only. A blocking delete is used deliberately; with
    # --wait=false the readiness poll below can pass against the old pods.
    # Same reasoning per set in multi-query mode: every set's consumers were
    # assigned against the old topic and must re-assign against the new one.
    BRIDGE_SETS=("kafka-tcp-bridge")
    if [ "$MULTI" = true ]; then
        BRIDGE_SETS=()
        for sl in "${QUERY_SLUGS[@]}"; do BRIDGE_SETS+=("kafka-tcp-bridge-${sl}"); done
    fi
    for sts in "${BRIDGE_SETS[@]}"; do
        kubectl delete pod -n kafka -l "app=${sts}"
    done
    for sts in "${BRIDGE_SETS[@]}"; do
        BRIDGE_REPLICAS=$(kubectl get statefulset "$sts" -n kafka -o jsonpath='{.spec.replicas}')
        for _ in $(seq 1 120); do
            READY=$(kubectl get statefulset "$sts" -n kafka -o jsonpath='{.status.readyReplicas}' 2>/dev/null)
            [ "${READY:-0}" = "$BRIDGE_REPLICAS" ] && break
            sleep 2
        done
    done
    [ "${READY:-0}" = "$BRIDGE_REPLICAS" ] || { echo "only ${READY:-0}/${BRIDGE_REPLICAS} bridge replicas Ready"; exit 1; }
) > /tmp/nes-topic-reset.log 2>&1 &
TOPIC_PID=$!

wait "$RTRACKER_PID" || { echo "ERROR: rtracker restart failed:"; cat /tmp/nes-rtracker-restart.log; exit 1; }
wait "$TOPIC_PID"    || { echo "ERROR: topic/bridge reset failed:"; cat /tmp/nes-topic-reset.log; exit 1; }

# Barrier: exactly one rtracker pod must remain before the sink is allowed to
# connect. The Deployment uses strategy Recreate, but a terminating pod can
# still briefly back the Service, which would point the sink at a dying pod.
for _ in $(seq 1 30); do
    if [ "$MULTI" = true ]; then
        # One pod per query's rtracker; ready when all of them are.
        RTRACKER_PODS=$(kubectl get pod -l 'app in ('"$(IFS=,; echo "${QUERY_SLUGS[*]/#/rtracker-nebula-}")"')' \
                            --no-headers 2>/dev/null | grep -c Running || echo 0)
        [ "$RTRACKER_PODS" = "${#QUERY_SLUGS[@]}" ] && break
    fi
    RTRACKER_PODS=$(kubectl get pod -l app=rtracker-nebula --no-headers 2>/dev/null | wc -l)
    [ "$RTRACKER_PODS" = "1" ] && break
    sleep 2
done

# kubectl rollout status only confirms pod readiness, not that kube-proxy has
# finished wiring the Service endpoint. Without this a query submitted right
# after the restart can hit "Connection refused" opening its sink.
# In multi-query mode there is no shared rtracker-nebula Service, so checking
# that name found nothing, warned, and carried on -- leaving the per-query
# rtrackers unchecked. Q3's sink then lost the race and the query died with
# "Could not connect to: rtracker-nebula-q3:9002. Connection refused" while Q1,
# whose rtracker happened to be ready, ran fine. Every sink a query will open
# has to be verified, not just one.
RTRACKER_SERVICES=("rtracker-nebula")
if [ "$MULTI" = true ]; then
    RTRACKER_SERVICES=()
    for sl in "${QUERY_SLUGS[@]}"; do RTRACKER_SERVICES+=("rtracker-nebula-${sl}"); done
fi
for svc in "${RTRACKER_SERVICES[@]}"; do
    RTRACKER_EP=""
    for _ in $(seq 1 30); do
        RTRACKER_EP=$(kubectl get endpoints "$svc" -o jsonpath='{.subsets[0].addresses[0].ip}' 2>/dev/null)
        [ -n "$RTRACKER_EP" ] && break
        sleep 1
    done
    if [ -z "$RTRACKER_EP" ]; then
        echo "ERROR: $svc has no ready Service endpoint after 30s; its query's sink would fail."
        exit 1
    fi
    echo "  $svc endpoint ready at $RTRACKER_EP"
done
echo "rtracker restarted (pods: ${RTRACKER_PODS:-?}, endpoint ${RTRACKER_EP:-none}) and topic '$KAFKA_TOPIC' recreated empty."

# Measurement-hygiene check: the Flink side of the thesis shares this cluster.
CO_TENANTS=$(kubectl get pods -A --no-headers 2>/dev/null | grep -cE "luftdaten-job|flink-kubernetes-operator" || true)
if [ "${CO_TENANTS:-0}" -gt 0 ]; then
    echo "NOTE: $CO_TENANTS Flink-side pod(s) are running in this cluster during a NebulaStream measurement."
    echo "      Recorded in run metadata as co_tenant_pods. Use run_all_queries.sh --isolate to scale them to zero."
fi

PREP_DONE_EPOCH=$(date +%s)

# ---------------------------------------------------------------------------
# Deploy the query under test
# ---------------------------------------------------------------------------
# All queries are registered before datagen starts, so every one of them sees
# the stream from the first record. A query registered later would miss the
# opening burst and its latency would not be comparable with the others or with
# the single-query baselines.
QUERY_IDS=()
QUERY_FILES_REMOTE=()
if [ "$MULTI" = true ]; then
    for q in "${QUERY_FILES[@]}"; do
        echo "Submitting query $q..."
        RAW="$(kubectl exec deploy/nebula-cli -- nes-cli -t "/catalog/multiquery/${q}" start)"
        echo "$RAW"
        QID=$(echo "$RAW" | python3 -c 'import json,sys; print(json.load(sys.stdin)["query_id"])' 2>/dev/null || true)
        [ -z "$QID" ] && QID=$(echo "$RAW" | grep -oP '"query_id"\s*:\s*"\K[^"]+' || true)
        [ -z "$QID" ] && QID=$(echo "$RAW" | awk 'NF{line=$0} END{print line}')
        [ -z "$QID" ] && { echo "ERROR: could not parse query_id for $q."; exit 1; }
        QUERY_IDS+=("$QID")
        QUERY_FILES_REMOTE+=("/catalog/multiquery/${q}")
        echo "  query id: $QID"
        # nes-cli start prints a codename that is NOT unique per query in this
        # build -- two submissions returned the same "wild_quarter" -- so the id
        # it yields cannot address a specific query for status or stop. The
        # authoritative identifier is local_query_id from `status`, captured
        # after all submissions below.
    done
    QUERY_ID="${QUERY_IDS[0]}"
    # Replace the codenames with the real per-query ids, and fail loudly if any
    # query did not reach Running: a Failed query still occupies its slot and
    # would otherwise be measured as silence.
    STATUS_JSON=$(kubectl exec deploy/nebula-cli -- nes-cli \
        -t "${QUERY_FILES_REMOTE[0]}" status 2>/dev/null || echo '[]')
    mapfile -t REAL_IDS < <(echo "$STATUS_JSON" | python3 -c '
import json,sys
try: qs=json.load(sys.stdin)
except Exception: qs=[]
for q in qs: print(q.get("local_query_id",""), q.get("query_status",""))' )
    RUNNING=0
    for line in "${REAL_IDS[@]}"; do
        [ -n "$line" ] || continue
        echo "  registered: $line"
        case "$line" in *Running*) RUNNING=$((RUNNING+1)) ;; esac
    done
    if [ "$RUNNING" -ne "${#QUERY_FILES[@]}" ]; then
        echo "ERROR: ${RUNNING}/${#QUERY_FILES[@]} queries reached Running."
        echo "       A failed query is not measurable; check the worker log for its sink error."
        exit 1
    fi
    echo "All ${#QUERY_IDS[@]} queries registered before load starts."
    QUERY_READY_EPOCH=$(date +%s)
    sleep 5
    start_timeline_logging
    start_resource_logging
else
echo "Submitting query $QUERY_FILE..."
RAW_OUT=$(kubectl exec deploy/nebula-cli -- nes-cli -t "/catalog/${QUERY_FILE}" start)
echo "$RAW_OUT"
# Docs show `{"query_id": "..."}` but the tt-tcp-sink build prints the bare id
# on its own line — try JSON first, then fall back to the last non-empty line.
QUERY_ID=$(echo "$RAW_OUT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["query_id"])' 2>/dev/null || true)
[ -z "$QUERY_ID" ] && QUERY_ID=$(echo "$RAW_OUT" | grep -oP '"query_id"\s*:\s*"\K[^"]+' || true)
[ -z "$QUERY_ID" ] && QUERY_ID=$(echo "$RAW_OUT" | awk 'NF{line=$0} END{print line}')
[ -z "$QUERY_ID" ] && { echo "ERROR: could not parse query_id from nes-cli output above."; exit 1; }
echo "Query id: $QUERY_ID"
QUERY_IDS=("$QUERY_ID")
QUERY_FILES_REMOTE=("/catalog/${QUERY_FILE}")
QUERY_READY_EPOCH=$(date +%s)

# nes-cli start is synchronous from the CLI's point of view (it exits once the
# worker has accepted the query). Short grace period before load starts.
sleep 5

# Started now, before datagen, so the timeline captures the baseline (lag=0)
# period as well as the burst.
start_timeline_logging
start_resource_logging
fi

# ---------------------------------------------------------------------------
# Load generation
# ---------------------------------------------------------------------------
echo "Starting datagen job..."
kubectl delete job nebula-datagen-run --ignore-not-found
kubectl apply -f "$DATAGEN_JOB_YAML"
DATAGEN_APPLIED_EPOCH=$(date +%s)

echo "Waiting for the datagen pod to run..."
DATAGEN_POD=""
for _ in $(seq 1 120); do
    DATAGEN_POD=$(kubectl get pod -l job-name=nebula-datagen-run -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
    [ -n "$DATAGEN_POD" ] && [ "$(kubectl get pod "$DATAGEN_POD" -o jsonpath='{.status.phase}' 2>/dev/null)" = "Running" ] && break
    sleep 1
done
[ -z "$DATAGEN_POD" ] && { echo "ERROR: datagen pod never appeared."; exit 1; }
DATAGEN_RUNNING_EPOCH=$(date +%s)
echo "datagen pod $DATAGEN_POD running after $((DATAGEN_RUNNING_EPOCH - DATAGEN_APPLIED_EPOCH))s."

DATAGEN_IMAGE_ID=$(kubectl get pod "$DATAGEN_POD" -o jsonpath='{.status.containerStatuses[0].imageID}' 2>/dev/null || echo "unknown")

# Stream the generator's log to disk from here on, rather than reading it once
# at the end: the Job has ttlSecondsAfterFinished, so the pod is
# garbage-collected shortly after generation stops — well before the observation
# window closes — and a `kubectl logs` at the end captured nothing at all.
DATAGEN_LOG="$BENCHMARK_TIMELINE_DIR/datagen_${TIMESTAMP}.log"
# 200>&- : do NOT let this outlive run.sh holding the flock. Every child
# inherits fd 200 (the lockfile opened at the top of this script) unless it is
# closed explicitly, and an orphan that keeps it open makes every FUTURE run
# abort with "another instance of run.sh is already running" even though none
# is. The timeline and resource loggers already close it; these did not.
kubectl logs -f "$DATAGEN_POD" --timestamps > "$DATAGEN_LOG" 2>/dev/null 200>&- &
DATAGEN_LOG_PID=$!

# The generator loads the whole 3.8 GB CSV into memory BEFORE it emits anything,
# and its own `duration` timer only starts after that. It also buffers stdout,
# so the only reliable readiness signal is the topic's first record. Anchoring
# the measurement window here (instead of at Job creation) is what makes the
# observed window match the configured duration.
echo "Waiting for the first record to reach Kafka (CSV load in progress)..."
PRODUCTION_START_EPOCH=""
for _ in $(seq 1 300); do
    OFFS=$(topic_end_offsets)
    if [ -n "$OFFS" ] && [ "$OFFS" -gt 0 ]; then
        PRODUCTION_START_EPOCH=$(date +%s)
        break
    fi
    sleep 2
done
if [ -z "$PRODUCTION_START_EPOCH" ]; then
    echo "ERROR: no records were produced within 600s of the datagen pod starting."
    kubectl logs "$DATAGEN_POD" --tail=40 2>/dev/null || true
    exit 1
fi
DATAGEN_LOAD_SECONDS=$((PRODUCTION_START_EPOCH - DATAGEN_RUNNING_EPOCH))
PRODUCTION_START_TIME=$(iso_now)
echo "First record observed after ${DATAGEN_LOAD_SECONDS}s of CSV loading."
echo "Measurement window: ${OBSERVE_SECONDS}s starting now."

# ---------------------------------------------------------------------------
# Optional: capture the burst pattern as actually produced. Runs in the
# background, concurrently with the observe/drain window below, against the
# nebula-datagen Service's TCP broadcast (independent of the Kafka publish
# path, so this cannot perturb the measurement). One period is enough to show
# a full burst/baseline/silent-tail cycle; +30s covers the port-forward's own
# connection setup so the capture doesn't miss the very start of a period.
#
# Ported from luftdaten-flink/run.sh, including a fix discovered there: "first
# record in Kafka" (used to gate everything above) does not prove the
# generator's TCP acceptor is bound yet -- it runs on a separate thread from
# Kafka publishing, so there is a real startup race. A bare `/dev/tcp` probe
# against the LOCAL forwarded port cannot detect this: kubectl port-forward
# accepts the local connection immediately and only discovers the remote pod
# port isn't listening a moment later, at which point (observed in practice)
# it doesn't just fail that one connection -- the whole port-forward process
# exits ("lost connection to pod"), taking down the tunnel for every
# subsequent attempt too. So instead of trusting a probe, launch the real
# capture and check a few seconds later whether it is still alive: a
# connection-refused failure exits almost immediately, while a successful
# connection is still blocked reading the stream.
# ---------------------------------------------------------------------------
PATTERN_PLOT_PID=""
PATTERN_PORTFWD_PID=""
if [ -n "$PLOT_PATTERN_OUT" ]; then
    PATTERN_LOCAL_PORT=${PATTERN_LOCAL_PORT:-19093}
    # Capture the WHOLE run, not one period. This was DATAGEN_PERIOD_MS/1000+30,
    # which for the standard 600s/300s-period config stopped at 330s -- right as
    # the second burst began, so every archived burst_pattern.png shows one burst
    # and a truncated stub of the next, and cannot be used to show the load over
    # a full run.
    PATTERN_CAPTURE_SECONDS=$(( DATAGEN_DURATION + 30 ))
    # patternTest_timeseries.py's --timeout is a per-read socket timeout, not a
    # capture budget: it raises (uncaught) the instant no byte arrives within
    # that window. The burst pattern's own silent tail (SILENT_SECONDS,
    # computed above in Preflight 2) routinely exceeds the script's 5s
    # default, which crashes the capture partway through every single time
    # this pattern is used -- so it must always be overridden here, not just
    # when SILENT_SECONDS>0.
    PATTERN_READ_TIMEOUT=$(( ${SILENT_SECONDS:-0} + 30 ))
    [ "$PATTERN_READ_TIMEOUT" -lt 30 ] && PATTERN_READ_TIMEOUT=30
    mkdir -p "$(dirname "$PLOT_PATTERN_OUT")"
    PATTERN_PY=venv/bin/python3; [ -x "$PATTERN_PY" ] || PATTERN_PY=python3

    for attempt in 1 2 3 4 5; do
        # 200>&- : see the note on the datagen log streamer. This is the
        # process that was caught holding the lock after its own run had died,
        # wedging a whole suite on "already running".
        kubectl port-forward svc/nebula-datagen "${PATTERN_LOCAL_PORT}:9090" \
            > /tmp/nes-pattern-portforward.log 2>&1 200>&- &
        PATTERN_PORTFWD_PID=$!
        sleep 2

        echo "Capturing burst pattern for ${PATTERN_CAPTURE_SECONDS}s (read timeout ${PATTERN_READ_TIMEOUT}s) -> $PLOT_PATTERN_OUT (attempt ${attempt}/5, background)..."
        "$PATTERN_PY" infra/datagen_parallel/patternTest_timeseries.py \
            --host 127.0.0.1 --port "$PATTERN_LOCAL_PORT" \
            --timeout "$PATTERN_READ_TIMEOUT" \
            --duration "$PATTERN_CAPTURE_SECONDS" \
            --out "$PLOT_PATTERN_OUT" \
            --csv "${PLOT_PATTERN_OUT%.png}.csv" \
            > /tmp/nes-pattern-plot.log 2>&1 200>&- &
        PATTERN_PLOT_PID=$!

        sleep 3
        if kill -0 "$PATTERN_PLOT_PID" 2>/dev/null; then
            break
        fi
        echo "  pattern capture failed fast (port-forward likely raced the generator's TCP bind) -- retrying..."
        kill "$PATTERN_PORTFWD_PID" 2>/dev/null || true
        wait "$PATTERN_PORTFWD_PID" 2>/dev/null || true
        PATTERN_PLOT_PID=""
        PATTERN_PORTFWD_PID=""
        sleep 2
    done
    [ -z "$PATTERN_PLOT_PID" ] && echo "  WARNING: burst pattern capture did not connect after 5 attempts -- see /tmp/nes-pattern-plot.log"
fi

progress_bar "$OBSERVE_SECONDS"

# ---------------------------------------------------------------------------
# Drain: keep observing until the pipeline has stopped producing output, so the
# post-burst recovery tail is in the data instead of being cut off mid-drain.
#
# The stop condition is measured directly from the growth of rtracker's latency
# log. Two conditions that look equivalent are NOT usable:
#   * consumer lag == 0 — it returns to zero during the generator's silent tail
#     (see Preflight 2), so a lag-only gate would stop the run halfway through;
#   * `kubectl wait --for=condition=complete job/nebula-datagen-run` — the Job only
#     completes at duration + CSV-load, well after the last record is consumed.
# Lag is still recorded, as a cross-check, but the log is what decides.
# ---------------------------------------------------------------------------
if [ "$MULTI" = true ]; then
    # In multi-query mode the drain gate watches the FIRST query's rtracker as a
    # proxy for the pipeline going quiet. All queries share one datagen, so they
    # stop receiving at the same time; per-query completeness is verified from
    # each log's own size when they are collected below.
    RTRACKER_POD=$(kubectl get pod -l "app=rtracker-nebula-${QUERY_SLUGS[0]}" -o jsonpath='{.items[0].metadata.name}')
    LATENCY_REMOTE_WATCH="/app/latency-logs/latency_output_${QUERY_SLUGS[0]}.log"
else
    RTRACKER_POD=$(kubectl get pod -l app=rtracker-nebula -o jsonpath='{.items[0].metadata.name}')
    LATENCY_REMOTE_WATCH=/app/latency-logs/latency_output.log
fi
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-240}
LOG_STABLE_SECONDS=${LOG_STABLE_SECONDS:-45}
echo "Waiting for output to stop (log stable for ${LOG_STABLE_SECONDS}s, timeout ${DRAIN_TIMEOUT}s)..."
DRAIN_START=$(date +%s)
DRAINED=false
LAST_SIZE=-1
STABLE_SINCE=$(date +%s)
while [ $(( $(date +%s) - DRAIN_START )) -lt "$DRAIN_TIMEOUT" ]; do
    # Sum every query's log, not just the first one's. Watching one sink is
    # not sufficient when several are still receiving: the first query can go
    # quiet while another is still draining, and collection would then copy a
    # file that is still growing -- which is how Q3's copy came up 812KB short.
    # A sum is stable only when every contributing log is stable.
    if [ "$MULTI" = true ]; then
        SIZE=0
        for _sl in "${QUERY_SLUGS[@]}"; do
            _pod=$(kubectl get pod -l "app=rtracker-nebula-${_sl}" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
            [ -n "$_pod" ] || continue
            _sz=$(kubectl exec "$_pod" -- stat -c %s "/app/latency-logs/latency_output_${_sl}.log" 2>/dev/null || echo 0)
            SIZE=$(( SIZE + ${_sz:-0} ))
        done
        [ "$SIZE" -eq 0 ] && SIZE="$LAST_SIZE"
    else
        SIZE=$(kubectl exec "$RTRACKER_POD" -- stat -c %s "$LATENCY_REMOTE_WATCH" 2>/dev/null || echo "$LAST_SIZE")
    fi
    if [ "$SIZE" != "$LAST_SIZE" ]; then
        LAST_SIZE="$SIZE"
        STABLE_SINCE=$(date +%s)
    elif [ $(( $(date +%s) - STABLE_SINCE )) -ge "$LOG_STABLE_SECONDS" ]; then
        DRAINED=true
        break
    fi
    sleep 5
done
DRAIN_SECONDS=$(( $(date +%s) - DRAIN_START ))
if [ "$DRAINED" = true ]; then
    echo "Output stopped; latency log stable at ${LAST_SIZE} bytes after ${DRAIN_SECONDS}s."
else
    echo "WARNING: output was still arriving when the ${DRAIN_TIMEOUT}s drain budget ran out —"
    echo "         this run ends mid-drain and its latency tail is truncated."
fi

TOTAL_PRODUCED=$(topic_end_offsets)
FINAL_LAG=$(consumer_lag)

stop_timeline_logging
stop_resource_logging

RUN_END_TIME=$(iso_now)
RUN_END_EPOCH=$(date +%s)
RUN_DURATION=$((RUN_END_EPOCH - RUN_START_EPOCH))
MEASURED_WINDOW=$((RUN_END_EPOCH - PRODUCTION_START_EPOCH))
echo "Run ended at: $RUN_END_TIME (epoch: $RUN_END_EPOCH)"
echo "Wall clock total: ${RUN_DURATION}s | measured window: ${MEASURED_WINDOW}s | records produced: ${TOTAL_PRODUCED:-NA}"

# ---------------------------------------------------------------------------
# Collect results
# ---------------------------------------------------------------------------
if [ -n "$PATTERN_PLOT_PID" ]; then
    echo "Waiting for burst pattern capture to finish..."
    wait "$PATTERN_PLOT_PID" 2>/dev/null || echo "  (pattern capture exited non-zero; see /tmp/nes-pattern-plot.log)"
    if [ -s "$PLOT_PATTERN_OUT" ]; then
        echo "  burst pattern plot: $PLOT_PATTERN_OUT"
    else
        echo "  WARNING: no burst pattern plot was produced — check /tmp/nes-pattern-plot.log"
    fi
fi
[ -n "$PATTERN_PORTFWD_PID" ] && kill "$PATTERN_PORTFWD_PID" 2>/dev/null || true

echo "Collecting datagen log..."
kill "$DATAGEN_LOG_PID" 2>/dev/null || true
wait "$DATAGEN_LOG_PID" 2>/dev/null || true
DATAGEN_LOG_PID=""
if [ -s "$DATAGEN_LOG" ]; then
    echo "  datagen log: $(wc -l < "$DATAGEN_LOG") lines"
    grep -E "Schedule:|Accounting:|error|Error|LOST" "$DATAGEN_LOG" | tail -5 || true
else
    echo "  WARNING: the datagen log is empty — the generator's own record counts are not available."
fi

echo "Collecting worker logs..."
# Without these there is no way after the fact to tell whether a short latency
# trace means the query stopped, the worker died, or the generator went quiet.
kubectl logs deploy/nebula-worker --tail=-1 > "$BENCHMARK_TIMELINE_DIR/nebula-worker.log" 2>&1 || \
    echo "  WARNING: could not capture nebula-worker logs."
kubectl get pods -o wide > "$BENCHMARK_TIMELINE_DIR/pods_at_end.txt" 2>&1 || true
kubectl get pods -n kafka -o wide >> "$BENCHMARK_TIMELINE_DIR/pods_at_end.txt" 2>&1 || true
WORKER_RESTARTS=$(kubectl get pod -l "$WORKER_POD_LABEL" -o jsonpath='{.items[0].status.containerStatuses[0].restartCount}' 2>/dev/null || echo "null")
# Pod NAME and START TIME, not just the restart count. restartCount stays 0 when
# one pod serves several queries in a row -- the container never restarted, it
# just kept running -- so it cannot distinguish "fresh process" from "fourth
# query on the same heap". Two consecutive queries reporting the same
# worker_pod are sharing a process, and their memory figures are not
# independent; analyze_all_results.py checks exactly this.
WORKER_POD=$(kubectl get pod -l "$WORKER_POD_LABEL" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
WORKER_POD_START=$(kubectl get pod -l "$WORKER_POD_LABEL" -o jsonpath='{.items[0].status.startTime}' 2>/dev/null || echo "")

echo "Collecting results..."
# Only latency_output.log — timestamped_tuples.log is rtracker's internal spool
# (~0.95x the size of the latency log) that nothing in this repo ever reads.
# kubectl cp defaults to --retries=0, so ONE interrupted tar stream ends the
# copy with "Dropping out copy after 0 retries" -- and it leaves a TRUNCATED
# file behind. Q3 of the 20260827 suite lost its tail that way: 982,670,848 of
# 991,230,038 bytes, the missing 8.6 MB being the end of the measurement
# window. Nothing recovers it, because the next query's rtracker restart
# replaces the pod that holds the source.
#
# So: retry, and then PROVE the copy is complete instead of trusting the exit
# status. The size is read before and after the copy; output has been stable
# for the drain window by this point, so the two normally agree, and accepting
# either bound keeps a still-growing file from failing the run spuriously.
if [ "$MULTI" = true ]; then
    # One log per query, from that query's own rtracker. The generator gave each
    # sink its own pod and its own file name, which is what makes per-query
    # latency separable after the fact.
    for idx in "${!QUERY_SLUGS[@]}"; do
        sl="${QUERY_SLUGS[$idx]}"
        pod=$(kubectl get pod -l "app=rtracker-nebula-${sl}" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
        if [ -z "$pod" ]; then
            echo "  WARNING: no rtracker pod for ${sl}; its latency log is missing."
            continue
        fi
        remote="/app/latency-logs/latency_output_${sl}.log"
        before=$(kubectl exec "$pod" -- stat -c %s "$remote" 2>/dev/null || echo "")
        # `|| true`: kubectl cp can exit non-zero on a large transfer even when
        # the file arrives whole (Q3's 998MB copy did exactly that), and under
        # set -e that aborted the run AFTER the data was safely on disk. The
        # size comparison below is the real check, matching how the
        # single-query path validates its copy.
        kubectl cp --retries=5 "$pod":"$remote" "$LATENCY_DIR/latency_output_${sl}.log" || true
        local_bytes=$(stat -c %s "$LATENCY_DIR/latency_output_${sl}.log" 2>/dev/null || echo 0)
        after=$(kubectl exec "$pod" -- stat -c %s "$remote" 2>/dev/null || echo "")
        # One retry when the copy is short of what the pod holds NOW. The sink
        # is quiet by this point (the drain gate sums every log), so a second
        # attempt gets the whole file rather than chasing a moving target.
        if [ -n "$after" ] && [ "$local_bytes" -lt "$after" ]; then
            echo "  ${sl}: copy short (${local_bytes} of ${after}); retrying once..."
            kubectl cp --retries=5 "$pod":"$remote" "$LATENCY_DIR/latency_output_${sl}.log" || true
            local_bytes=$(stat -c %s "$LATENCY_DIR/latency_output_${sl}.log" 2>/dev/null || echo 0)
            after=$(kubectl exec "$pod" -- stat -c %s "$remote" 2>/dev/null || echo "$after")
        fi
        echo "  ${QUERY_NAMES[$idx]} -> latency_output_${sl}.log (${local_bytes} bytes, pod holds ${after:-?})"
        if [ -n "$after" ] && [ "$local_bytes" -lt "$after" ]; then
            echo "  WARNING: ${sl} log still short (${local_bytes} < ${after}) — tail is truncated."
        fi
    done
fi
if [ "$MULTI" = true ]; then
    echo "Per-query latency logs collected above; skipping the single-query copy."
else
LATENCY_REMOTE=/app/latency-logs/latency_output.log
REMOTE_BYTES_BEFORE=$(kubectl exec "$RTRACKER_POD" -- stat -c %s "$LATENCY_REMOTE" 2>/dev/null || echo "")
kubectl cp --retries=5 "$RTRACKER_POD":"$LATENCY_REMOTE" "$LATENCY_DIR/latency_output.log"
REMOTE_BYTES_AFTER=$(kubectl exec "$RTRACKER_POD" -- stat -c %s "$LATENCY_REMOTE" 2>/dev/null || echo "")
LOCAL_BYTES=$(stat -c %s "$LATENCY_DIR/latency_output.log" 2>/dev/null || echo 0)
if [ -n "$REMOTE_BYTES_AFTER" ] \
   && [ "$LOCAL_BYTES" != "$REMOTE_BYTES_AFTER" ] \
   && [ "$LOCAL_BYTES" != "${REMOTE_BYTES_BEFORE:-$REMOTE_BYTES_AFTER}" ]; then
    echo "ERROR: latency log copied short — $LOCAL_BYTES bytes of $REMOTE_BYTES_AFTER."
    echo "       Records are missing from the END of the measurement window, and the"
    echo "       pod-side copy does not survive the next query's rtracker restart."
    exit 1
fi

fi

PY=venv/bin/python3
[ -x "$PY" ] || PY=python3

if [ "$MULTI" = true ]; then
    # One summary plot per query, named by slug so they sit beside the logs.
    for sl in "${QUERY_SLUGS[@]}"; do
        [ -s "$LATENCY_DIR/latency_output_${sl}.log" ] || continue
        "$PY" ./latency-plotter.py --summary \
            "$LATENCY_DIR/latency_output_${sl}.log" \
            -o "$PLOTS_DIR/latency_plot_${sl}_${TIMESTAMP}.png" || true
    done
else
    "$PY" ./latency-plotter.py --summary \
        "$LATENCY_DIR/latency_output.log" \
        -o "$PLOTS_DIR/latency_plot_${TIMESTAMP}.png" || true
fi

echo "Stopping ${#QUERY_IDS[@]} quer$([ ${#QUERY_IDS[@]} -eq 1 ] && echo y || echo ies)..."
for idx in "${!QUERY_IDS[@]}"; do
    [ -n "${QUERY_IDS[$idx]:-}" ] || continue
    kubectl exec deploy/nebula-cli -- nes-cli \
        -t "${QUERY_FILES_REMOTE[$idx]}" stop "${QUERY_IDS[$idx]}" || true
done
QUERY_IDS=()
QUERY_ID=""
kubectl delete job nebula-datagen-run --ignore-not-found

# ---------------------------------------------------------------------------
# Run metadata — everything needed to interpret or reproduce this run, in one
# file, with the same field names the flink harness writes so the two can be
# compared by the same tooling.
# ---------------------------------------------------------------------------
METADATA_DIR="${RUN_DIR:-.}/run_metadata"
mkdir -p "$METADATA_DIR"
METADATA_FILE="$METADATA_DIR/run_${TIMESTAMP}.json"

GIT_COMMIT=$(git rev-parse HEAD 2>/dev/null || echo "unknown")
GIT_DIRTY=$(test -n "$(git status --porcelain 2>/dev/null)" && echo true || echo false)
cat > "$METADATA_FILE" << EOF
{
  "system": "nebulastream",
  "timestamp": "$TIMESTAMP",
  "query_file": "$QUERY_FILE",
  "query_name": "$QUERY_NAME",
  "git_commit": "$GIT_COMMIT",
  "git_dirty": $GIT_DIRTY,
  "datagen_image_id": "$DATAGEN_IMAGE_ID",

  "start_time_utc": "$RUN_START_TIME",
  "end_time_utc": "$RUN_END_TIME",
  "start_epoch": $RUN_START_EPOCH,
  "end_epoch": $RUN_END_EPOCH,
  "wall_clock_seconds": $RUN_DURATION,

  "setup_seconds": $((PREP_DONE_EPOCH - RUN_START_EPOCH)),
  "query_start_seconds": $((QUERY_READY_EPOCH - PREP_DONE_EPOCH)),
  "datagen_pod_start_seconds": $((DATAGEN_RUNNING_EPOCH - DATAGEN_APPLIED_EPOCH)),
  "datagen_csv_load_seconds": $DATAGEN_LOAD_SECONDS,

  "production_start_utc": "$PRODUCTION_START_TIME",
  "production_start_epoch": $PRODUCTION_START_EPOCH,
  "observe_seconds_requested": $OBSERVE_SECONDS,
  "measured_window_seconds": $MEASURED_WINDOW,
  "drain_seconds": $DRAIN_SECONDS,
  "drained": $DRAINED,
  "final_consumer_lag": ${FINAL_LAG:-null},
  "nebula_worker_restart_count": ${WORKER_RESTARTS:-null},
  "nebula_worker_pod": $( [ -n "$WORKER_POD" ] && echo "\"$WORKER_POD\"" || echo null ),
  "nebula_worker_pod_start": $( [ -n "$WORKER_POD_START" ] && echo "\"$WORKER_POD_START\"" || echo null ),
  "restart_worker_between_queries": ${RESTART_WORKER_BETWEEN_QUERIES:-true},

  "datagen": {
    "data_rate_per_period": $DATAGEN_DATA_RATE,
    "period_ms": $DATAGEN_PERIOD_MS,
    "duration_seconds": $DATAGEN_DURATION,
    "burst_fraction": ${DATAGEN_FRACTION:-null},
    "burst_distribution": ${DATAGEN_DISTRIBUTION:-null},
    "expected_records": $EXPECTED_RECORDS,
    "records_produced": ${TOTAL_PRODUCED:-null},
    "expected_silent_tail_seconds_per_period": ${SILENT_SECONDS:-null},
    "dataset_rows": $DATASET_ROWS,
    "dataset_wrapped": $( [ "$EXPECTED_RECORDS" -gt "$DATASET_ROWS" ] && echo true || echo false )
  },

  "kafka_topic": "$KAFKA_TOPIC",
  "kafka_group_prefix": "$BRIDGE_GROUP_PREFIX",
  "kafka_partitions": $(awk '/partitions:/ {print $2; exit}' k8s/KafkaTopic.yaml),
  "bridge_replicas": $(kubectl get statefulset kafka-tcp-bridge -n kafka -o jsonpath='{.spec.replicas}' 2>/dev/null || echo null),
  "co_tenant_pods": ${CO_TENANTS:-0}
}
EOF
echo "Metadata saved: $METADATA_FILE"

# Loud, explicit reconciliation of intended vs delivered load. Without this a
# run that produced fewer records than configured (flush timeout, QUEUE_FULL
# drops, an activeDeadlineSeconds kill, an OOM) is indistinguishable from a
# clean one in the stored artifacts.
if [ -n "${TOTAL_PRODUCED:-}" ] && [ "$TOTAL_PRODUCED" -gt 0 ]; then
    SHORTFALL_PCT=$(awk -v p="$TOTAL_PRODUCED" -v e="$EXPECTED_RECORDS" 'BEGIN{ if (e>0) printf "%.2f", 100*(e-p)/e; else print "0" }')
    echo "Load delivered: $TOTAL_PRODUCED / $EXPECTED_RECORDS expected records (shortfall ${SHORTFALL_PCT}%)"
    awk -v s="$SHORTFALL_PCT" 'BEGIN{ if (s > 1.0 || s < -1.0) exit 1 }' || \
        echo "  !! WARNING: delivered record count deviates >1% from the configured schedule — treat this run's throughput numbers with care."
else
    echo "  !! WARNING: could not read the produced record count from Kafka."
fi

# Snapshot the exact configuration this run used, so a result directory is
# self-describing and does not depend on the repo still being at that commit.
CONFIG_SNAPSHOT="${RUN_DIR:-.}/config_snapshot"
mkdir -p "$CONFIG_SNAPSHOT"
cp "$DATAGEN_CONFIG_YAML" "$DATAGEN_JOB_YAML" \
   k8s/KafkaTopic.yaml k8s/KafkaTcpBridge.yaml k8s/RtrackerNebulaConfig.yaml \
   k8s/NebulaWorkerDeployment.yaml "queries/$QUERY_FILE" .env "$CONFIG_SNAPSHOT/" 2>/dev/null || true

echo "Done."
