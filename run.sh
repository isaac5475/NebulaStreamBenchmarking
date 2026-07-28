#!/bin/bash
# run.sh
#
# Single-query NES (NebulaStream) benchmark orchestrator. Modeled on
# luftdaten-flink/run.sh -- sets up Minikube + Kafka + the nebula
# worker/cli/bridge/rtracker stack, submits one query, runs it for
# SLEEP_SECONDS while logging Kafka lag, worker pod events, and resource
# usage, then collects latency results and stops the query.
#
# Usage:
#   ./run.sh <query-file> [--skip-build|-s] [--skip-rollout|-r]
#
# <query-file> is a filename under queries/ (e.g.
# Q1AQIHazardLevelStatelessFilterSPS30.yaml), mounted into both the
# nebula-worker and nebula-cli containers at /catalog/<query-file>.
#
# Prerequisite (not automated by this script, same as luftdaten-flink/run.sh):
# the SPS30 dataset (data/sps30_2021_parsed_timestamp_comma_separated_clean.csv)
# must already exist under /home/docker/dataset/ inside the Minikube node --
# see the commented-out sync block in luftdaten-flink/run.sh for the manual
# steps used to place it there.
set -e

# See luftdaten-flink/run.sh for the reasoning behind using flock instead of
# a PID file (stale PID reuse on long-uptime hosts). Distinct lockfile path
# from flink's so the two projects' run.sh scripts don't block each other.
LOCKFILE="/tmp/nes-run.lock"
exec 200>"$LOCKFILE"
if ! flock -n 200; then
    echo "ERROR: another instance of run.sh is already running."
    echo "Check for it with: ps aux | grep run.sh"
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/utils/progress_bar.sh"
source "$SCRIPT_DIR/utils/timeline_logging.sh"
source "$SCRIPT_DIR/utils/resource_logging.sh"

SKIP_BUILD=false
SKIP_ROLLOUT=false
QUERY_FILE=""
for arg in "$@"; do
    case "$arg" in
        --skip-build|-s)
            SKIP_BUILD=true
            ;;
        --skip-rollout|-r)
            SKIP_ROLLOUT=true
            ;;
        *)
            QUERY_FILE="$arg"
            ;;
    esac
done

if [ -z "$QUERY_FILE" ]; then
    echo "ERROR: usage: ./run.sh <query-file> [--skip-build|-s] [--skip-rollout|-r]"
    exit 1
fi

if [ ! -f "$SCRIPT_DIR/queries/$QUERY_FILE" ]; then
    echo "ERROR: queries/$QUERY_FILE not found."
    exit 1
fi

source ./.env
echo "Query: $QUERY_FILE"
echo "Sleep: $SLEEP_SECONDS"

# Config used by utils/timeline_logging.sh
KAFKA_TOPIC="bid"
KAFKA_BROKER_POD="my-cluster-dual-role-0"
KAFKA_NAMESPACE="kafka"
KAFKA_POLL_INTERVAL=2
KAFKA_EXEC_TIMEOUT=3
WORKER_POD_LABEL="app=nebula-worker"

echo "Checking Minikube status..."
if minikube status >/dev/null 2>&1; then
    echo "Minikube already running."
else
    echo "Starting Minikube"
    minikube start --driver=docker --cpus=12 --memory=12g
fi

echo "Syncing queries/ onto the Minikube node..."
# NebulaWorkerDeployment.yaml / NebulaCLIDeployment.yaml mount /home/docker/{queries,output,state}/
# as hostPaths -- paths on the Minikube node's own filesystem (a separate
# container under --driver=docker), not this repo checkout. Nothing copies
# queries/*.yaml there on its own, so nes-cli would otherwise fail with
# "Topology file specified with -t does not exist". Re-synced every run so
# query edits are always picked up.
minikube ssh -- "sudo mkdir -p /home/docker/queries /home/docker/output /home/docker/state && sudo chmod -R 0777 /home/docker/queries /home/docker/output /home/docker/state"
for f in "$SCRIPT_DIR"/queries/*.yaml; do
    minikube cp "$f" "/home/docker/queries/$(basename "$f")"
done

echo "Checking metrics-server (required for resource usage logging)..."
if ! minikube addons list 2>/dev/null | grep -q "metrics-server.*enabled"; then
    echo "Enabling metrics-server..."
    minikube addons enable metrics-server
    echo "Waiting a moment for metrics-server to start reporting..."
    sleep 15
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
kubectl apply -f k8s/KafkaTopic.yaml

echo "Checking nebula-worker / nebula-cli..."
if ! kubectl get deployment nebula-worker >/dev/null 2>&1; then
    # Service must exist before the Deployment or the worker crashes on a
    # DNS lookup of its own name (see README.md's Notes section).
    kubectl apply -f k8s/NebulaWorkerService.yaml
    kubectl apply -f k8s/NebulaWorkerDeployment.yaml
    kubectl apply -f k8s/NebulaCLIDeployment.yaml
    kubectl rollout status deployment/nebula-worker --timeout=120s
    kubectl rollout status deployment/nebula-cli --timeout=60s
else
    echo "nebula-worker/nebula-cli already running."
    if [ "${RESTART_WORKER_BETWEEN_QUERIES:-false}" = "true" ]; then
        echo "RESTART_WORKER_BETWEEN_QUERIES=true -- restarting nebula-worker..."
        kubectl rollout restart deployment/nebula-worker
        kubectl rollout status deployment/nebula-worker --timeout=120s
    fi
fi

if [ "$SKIP_BUILD" = true ]; then
    echo "Skipping image build/load (--skip-build)."
else
    # Must happen before kafka-tcp-bridge is deployed below -- on a fresh
    # cluster its StatefulSet has nothing to pull otherwise, and the
    # rollout-status wait times out (kafka-tcp-bridge:local is a local-only
    # tag, never in any registry).
    echo "Building images"
    (cd infra/latency-tracker && DOCKER_BUILDKIT=0 docker build -t nebula-rtracker:local .)
    (cd infra/datagen_parallel && DOCKER_BUILDKIT=0 docker build -t nebula-datagen:local -f docker/Dockerfile .)
    (cd bridge && DOCKER_BUILDKIT=0 docker build -t kafka-tcp-bridge:local .)
    minikube image load nebula-rtracker:local
    minikube image load nebula-datagen:local
    minikube image load kafka-tcp-bridge:local
fi

echo "Checking kafka-tcp-bridge..."
if ! kubectl get statefulset kafka-tcp-bridge -n kafka >/dev/null 2>&1; then
    kubectl apply -f k8s/KafkaTcpBridgeService.yaml
    kubectl apply -f k8s/KafkaTcpBridge.yaml
fi
kubectl rollout status statefulset/kafka-tcp-bridge -n kafka --timeout=600s

echo "Deploying rtracker-nebula..."
# Restarted every iteration, deliberately -- rtracker opens its
# spool_file/latency_output_file fresh on startup, so restarting is what
# keeps each query's collected latency_output.log isolated to that query
# instead of accumulating every query's data in one continuous file across
# the whole 5-query series.
kubectl delete configmap/rtracker-config --ignore-not-found
kubectl apply -f k8s/RtrackerNebulaConfig.yaml
kubectl apply -f k8s/RtrackerNebulaDeployment.yaml
kubectl apply -f k8s/RtrackerNebulaService.yaml
kubectl rollout restart deployment/rtracker-nebula
kubectl rollout status deployment/rtracker-nebula

# kubectl rollout status only confirms pod readiness, not that
# kube-proxy/iptables have finished wiring the Service's endpoint to the new
# pod. Without this, a query submitted right after this restart can hit
# "Connection refused" opening its sink -- observed for real on Q5, where
# --skip-rollout also skipped the long Kafka-bridge restart that otherwise
# happened to leave enough buffer time for the endpoint to become routable.
echo "Waiting for rtracker-nebula Service endpoint..."
RTRACKER_EP=""
for _ in $(seq 1 30); do
    RTRACKER_EP=$(kubectl get endpoints rtracker-nebula -o jsonpath='{.subsets[0].addresses[0].ip}' 2>/dev/null)
    [ -n "$RTRACKER_EP" ] && break
    sleep 1
done
if [ -z "$RTRACKER_EP" ]; then
    echo "WARNING: rtracker-nebula has no ready Service endpoint after 30s -- query sink connection may fail."
fi

if [ "$SKIP_ROLLOUT" = true ]; then
    echo "Skipping Kafka topic reset / bridge rollout restart (--skip-rollout)."
else
    echo "Restarting Kafka topic to clear the state of the queues..."
    kubectl delete kafkatopic "$KAFKA_TOPIC" -n kafka --ignore-not-found
    kubectl apply -f k8s/KafkaTopic.yaml
    kubectl wait kafkatopic/"$KAFKA_TOPIC" -n kafka --for=condition=Ready --timeout=60s

    # The bridge's consumer.assign() runs exactly once at process startup and
    # doesn't recover from the topic/partition disappearing and reappearing
    # underneath it -- restart the StatefulSet so each replica re-subscribes
    # against the freshly recreated topic. This is the slow step (each of the
    # 8 replicas cycles sequentially, ~6-8 minutes total) -- --skip-rollout
    # trades cross-run topic isolation for iteration speed.
    echo "Restarting kafka-tcp-bridge against the fresh topic..."
    kubectl rollout restart statefulset/kafka-tcp-bridge -n kafka
    kubectl rollout status statefulset/kafka-tcp-bridge -n kafka --timeout=600s
fi

echo "Submitting query..."
RAW_OUT=$(kubectl exec deploy/nebula-cli -- nes-cli -t "/catalog/${QUERY_FILE}" start)
echo "$RAW_OUT"
# Docs show `{"query_id": "..."}` but the actual tt-tcp-sink build just prints
# the bare id on its own line -- try JSON first (in case some build really
# does emit it), then fall back to the last non-empty line of output.
QUERY_ID=$(echo "$RAW_OUT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["query_id"])' 2>/dev/null || true)
if [ -z "$QUERY_ID" ]; then
    QUERY_ID=$(echo "$RAW_OUT" | grep -oP '"query_id"\s*:\s*"\K[^"]+' || true)
fi
if [ -z "$QUERY_ID" ]; then
    QUERY_ID=$(echo "$RAW_OUT" | awk 'NF{line=$0} END{print line}')
fi
if [ -z "$QUERY_ID" ]; then
    echo "ERROR: could not parse query_id from nes-cli output above."
    exit 1
fi
echo "Query id: $QUERY_ID"

# No REST/CRD status to poll here (unlike Flink's FlinkDeployment) -- nes-cli
# start is documented as synchronous from the CLI's point of view (it exits
# once the worker has accepted the query, which then keeps running). Give it
# a short fixed grace period before starting datagen.
sleep 5

# Started now, before datagen, so the timeline captures the baseline (lag=0)
# period as well as the burst.
start_timeline_logging
start_resource_logging

echo "Starting datagen job..."
kubectl delete job datagen-run --ignore-not-found
kubectl apply -f k8s/NebulaDatagenJob.yaml

echo "Benchmark started."
progress_bar "$SLEEP_SECONDS"

stop_timeline_logging
stop_resource_logging

echo "Collecting results..."
# A results-collection hiccup on one query shouldn't take down the rest of a
# 5-query run_all_jobs.sh series -- none of this block is allowed to trip
# set -e and abort the run outright, only warn and move on to teardown.
RTRACKER_POD=$(kubectl get pod -l app=rtracker-nebula -o jsonpath='{.items[0].metadata.name}')
if ! kubectl cp "$RTRACKER_POD":/app/latency-logs/. ./latency-logs/; then
    echo "WARNING: kubectl cp of latency logs failed -- skipping plot generation for this run."
else
    TIMESTAMP=$(date +%Y%m%d_%H%M%S)
    if python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt; then
        python3 ./latency-plotter.py --summary \
            latency-logs/latency_output.log \
            -o "plots/latency_plot_${TIMESTAMP}.png" || echo "WARNING: latency-plotter.py failed -- continuing without a plot for this run."
    else
        echo "WARNING: could not set up the plotting venv -- continuing without a plot for this run."
    fi
fi

echo "Stopping query..."
kubectl exec deploy/nebula-cli -- nes-cli -t "/catalog/${QUERY_FILE}" stop "$QUERY_ID" || true
kubectl delete job datagen-run --ignore-not-found

echo "Done."
