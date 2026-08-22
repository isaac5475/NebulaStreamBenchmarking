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
#     against long-lived nebula-worker Deployments, so the "wait for RUNNING"
#     step is replaced by parsing the returned query id.
#   * There is no Kafka at all. Three generator instances each serve a TCP
#     stream straight to their own worker, so there is no broker to poll for
#     offsets or consumer lag. The measurement window is therefore anchored on
#     rtracker's latency log growing from empty rather than on a first Kafka
#     record, and "records produced" is the sink's own output count (which is
#     post-filter, so it is NOT comparable to the generator's schedule).
#   * The load is split INSTANCES ways: one generator per worker, each serving a
#     disjoint set of SENSORS (utils/split_dataset.sh) at 1/INSTANCES the rate.
#     The query is ONE distributed query: N logical sources, an explicit
#     N-branch UNION, and `downstream:` links, so each worker filters its own
#     sensors and only worker-1 hosts the union and the rtracker sink. That is
#     only correct because the partitioning key is the queries' grouping key;
#     see queries/*.yaml and utils/split_dataset.sh.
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
RUN_DIR=""
QUERY_FILE=""
PLOT_PATTERN_OUT=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --skip-build|-s)     SKIP_BUILD=true; shift ;;
        --skip-infra)        SKIP_INFRA=true; shift ;;
        --run-dir)           RUN_DIR="$2"; shift 2 ;;
        --query)             QUERY_FILE="$2"; shift 2 ;;
        --plot-pattern-out)  PLOT_PATTERN_OUT="$2"; shift 2 ;;
        -*) echo "Unknown option: $1"; echo "Usage: ./run.sh [--query FILE] [--skip-build] [--skip-infra] [--run-dir DIR] [--plot-pattern-out FILE]"; exit 1 ;;
        *)  QUERY_FILE="$1"; shift ;;
    esac
done

[ -z "$QUERY_FILE" ] && { echo "ERROR: no query given. Usage: ./run.sh --query <file-under-queries/>"; exit 1; }
[ -f "$SCRIPT_DIR/queries/$QUERY_FILE" ] || { echo "ERROR: queries/$QUERY_FILE not found."; exit 1; }
QUERY_NAME="${QUERY_FILE%.yaml}"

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

WORKER_POD_LABEL="app=nebula-worker"
DATAGEN_POD_LABEL="app=nebula-datagen"

# Instance count for both tiers. They are 1:1 by construction — instance N's
# generator feeds instance N's worker — so a single number drives the worker
# rollout waits, the generator Job waits, and the per-instance log collection.
# Changing it here is NOT enough on its own: the manifests and the query
# topology list their instances explicitly. See README.md.
INSTANCES=${INSTANCES:-3}
# Which instance the optional burst-pattern capture samples. All instances run
# the identical schedule, so any one of them is representative.
PATTERN_INSTANCE=${PATTERN_INSTANCE:-1}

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

# ---------------------------------------------------------------------------
# Read the datagen schedule out of the ConfigMap so the harness can align its
# measurement window with the load it is actually about to generate, instead of
# a hardcoded SLEEP_SECONDS that has to be kept in sync by hand.
#
# Only the config-1.yaml block is read. The three blocks are required to be
# identical apart from data_source.file (see NebulaDatagenConfig.yaml), so
# instance 1 speaks for all of them — and the consistency check below fails the
# run loudly if that stops being true, rather than silently measuring against
# instance 1's schedule while the others generate something else.
# ---------------------------------------------------------------------------
dg() { awk -v key="$1" -v blk="$2" '
    $0 ~ ("^  " blk ":") {inblock=1; next}
    /^  [A-Za-z0-9._-]+\.yaml:/ {if (inblock) exit}
    inblock && $1 == key":" {gsub(/#.*/,"",$2); print $2+0; exit}
' "$DATAGEN_CONFIG_YAML"; }

dgp() { awk -v key="$1" -v blk="$2" '
    $0 ~ ("^  " blk ":") {inblock=1; next}
    /^  [A-Za-z0-9._-]+\.yaml:/ {if (inblock) exit}
    inblock && $2 == key":" {gsub(/#.*/,"",$3); print $3+0; exit}
' "$DATAGEN_CONFIG_YAML"; }

DATAGEN_DURATION=$(dg duration config-1.yaml)
DATAGEN_PERIOD_MS=$(dg period config-1.yaml)
DATAGEN_DATA_RATE=$(dg data_rate config-1.yaml)
DATAGEN_FRACTION=$(dgp fraction config-1.yaml)
DATAGEN_DISTRIBUTION=$(dgp distribution config-1.yaml)

# A per-instance schedule difference would show up in the results as skew
# between the three streams and would be extremely hard to attribute after the
# fact, so it is caught here instead.
for i in $(seq 2 "$INSTANCES"); do
    for field in duration period data_rate; do
        _v1=$(dg "$field" "config-1.yaml")
        _vi=$(dg "$field" "config-${i}.yaml")
        if [ "$_v1" != "$_vi" ]; then
            echo "ERROR: datagen instance $i disagrees with instance 1 on '$field' ($_vi vs $_v1)."
            echo "       The instances must share one schedule; only data_source.file may differ."
            echo "       Fix $DATAGEN_CONFIG_YAML before measuring anything."
            exit 1
        fi
    done
done

: "${DATAGEN_DURATION:=600}"
: "${DATAGEN_PERIOD_MS:=300000}"
: "${DATAGEN_DATA_RATE:=0}"

# Drain margin: how long to keep observing after the generator stops, so the
# backlog-drain tail (the most interesting part of a bursty run) is captured.
DRAIN_MARGIN=${DRAIN_MARGIN:-90}

# The measurement window starts when the first record reaches the sink, not when
# the datagen Job objects are created. SLEEP_SECONDS is still honoured if set, so
# existing invocations keep working, but the default is derived.
OBSERVE_SECONDS=${SLEEP_SECONDS:-$((DATAGEN_DURATION + DRAIN_MARGIN))}

# Aggregate load across all instances. The per-instance rate is what each
# generator is configured with; the aggregate is what the query actually sees
# once NES unions the streams, and it is the number comparable to the old
# single-generator setup.
DATAGEN_DATA_RATE_TOTAL=$((DATAGEN_DATA_RATE * INSTANCES))

echo "============================================================"
echo "Query: $QUERY_NAME"
echo "Topology      : $INSTANCES generators -> $INSTANCES workers, one distributed query (UNION, partitioned by sensor_id)"
echo "Datagen schedule (from $DATAGEN_CONFIG_YAML, config-1.yaml):"
echo "  data_rate     : $DATAGEN_DATA_RATE records per period per instance"
echo "                  ($DATAGEN_DATA_RATE_TOTAL total across $INSTANCES instances)"
echo "  period        : $DATAGEN_PERIOD_MS ms"
echo "  duration      : ${DATAGEN_DURATION}s"
echo "  fraction      : $DATAGEN_FRACTION (share of records inside the burst)"
echo "  distribution  : $DATAGEN_DISTRIBUTION (share of the period the burst occupies)"
echo "  observe window: ${OBSERVE_SECONDS}s from first record (drain margin ${DRAIN_MARGIN}s)"
echo "============================================================"

# --- Preflight 1: dataset wrap ------------------------------------------------
# The generator walks its CSV circularly (idx = (idx+1) % dataset.size()), and
# Q3/Q4/Q5 window on the dataset's own timestampParsed column. If it wraps,
# event time jumps ~2 years BACKWARDS mid-run and every record after the wrap is
# late, so the windowed queries silently drop it and stop emitting.
#
# The comparison is PER INSTANCE against THAT instance's own part. The parts are
# deliberately NOT equal -- they hold whole sensors, and sensors differ in size
# (see utils/split_dataset.sh) -- so an aggregate check would hide one instance
# wrapping while the totals still looked fine. Sizes come from the manifest the
# splitter writes, not from an assumed DATASET_ROWS/INSTANCES.
DATASET_ROWS=${DATASET_ROWS:-30265012}   # data rows in data.csv, excluding the line read_csv discards
EXPECTED_RECORDS_PER_INSTANCE=$(awk -v r="$DATAGEN_DATA_RATE" -v d="$DATAGEN_DURATION" -v p="$DATAGEN_PERIOD_MS" \
    'BEGIN{ printf "%d", r * (d * 1000.0 / p) }')
EXPECTED_RECORDS=$((EXPECTED_RECORDS_PER_INSTANCE * INSTANCES))
echo "Preflight: expected records = $EXPECTED_RECORDS_PER_INSTANCE per instance, $EXPECTED_RECORDS total"

SPLIT_MANIFEST=$(minikube ssh -- "cat /home/docker/dataset/split_manifest.txt 2>/dev/null" 2>/dev/null | tr -d '\r' || true)
if [ -z "$SPLIT_MANIFEST" ]; then
    echo "  !! WARNING: no split manifest on the node — cannot verify the parts are big enough."
    echo "  !! Run utils/split_dataset.sh (run.sh does this unless --skip-infra was passed)."
else
    WRAP_RISK=false
    while read -r PART ROWS SENSORS; do
        case "$PART" in ''|'#'*) continue ;; esac
        INST=$((PART + 1))
        if [ "$EXPECTED_RECORDS_PER_INSTANCE" -gt "$ROWS" ]; then
            echo "  !! WARNING: instance $INST will WRAP its part"
            echo "  !!   emits $EXPECTED_RECORDS_PER_INSTANCE but data_${PART}.csv holds only $ROWS rows ($SENSORS sensors)."
            echo "  !!   Event time jumps ~2 years backwards on wrap -> every windowed result after"
            echo "  !!   that point is silently wrong. Lower data_rate in $DATAGEN_CONFIG_YAML."
            WRAP_RISK=true
        else
            echo "  instance $INST: $ROWS rows ($SENSORS sensors), headroom $((ROWS - EXPECTED_RECORDS_PER_INSTANCE))"
        fi
    done <<< "$SPLIT_MANIFEST"
    [ "$WRAP_RISK" = true ] && echo "  !! At least one instance wraps — treat this run's windowed results as invalid."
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
# leave the NES query running, the datagen Jobs generating load, and the
# polling subshells alive, so the next query in the suite would run against a
# cluster still executing the previous one.
#
# The Jobs are deleted by label rather than by name: there are INSTANCES of them
# now, and a teardown that missed one would leave a generator streaming into a
# worker for the rest of its 780s deadline.
cleanup() {
    local rc=$?
    trap - EXIT INT TERM
    [ "$rc" -eq 0 ] || echo "run.sh exiting with status $rc — tearing down..."
    stop_timeline_logging >/dev/null 2>&1 || true
    stop_resource_logging >/dev/null 2>&1 || true
    for pid in ${DATAGEN_LOG_PIDS:-}; do kill "$pid" 2>/dev/null; done
    # Every submitted query has to be stopped, not just the first: a leftover
    # query keeps its worker busy and its source attached, so the next run in a
    # suite would measure a cluster still executing the previous one.
    for idx in "${!QUERY_IDS[@]}"; do
        [ -n "${QUERY_IDS[$idx]:-}" ] || continue
        kubectl exec deploy/nebula-cli -- nes-cli \
            -t "${QUERY_FILES_REMOTE[$idx]}" stop "${QUERY_IDS[$idx]}" >/dev/null 2>&1 || true
    done
    for pid in ${PATTERN_PLOT_PID:-} ${PATTERN_PORTFWD_PID:-}; do
        kill "$pid" 2>/dev/null || true
    done
    kubectl delete job -l "$DATAGEN_POD_LABEL" --ignore-not-found >/dev/null 2>&1 || true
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

    # Each generator instance reads its own third of the dataset, which has to
    # exist on the node before any of them start. The splitter is idempotent
    # and skips the ~3.7 GB pass when the parts are already present and newer
    # than data.csv, so this costs one ssh round-trip on every run after the
    # first. It is deliberately NOT backgrounded: the datagen Jobs below mount
    # these files, and a Job that starts against a half-written split would
    # read a truncated CSV and silently generate less load.
    echo "Ensuring the dataset is split into $INSTANCES parts on the Minikube node..."
    minikube cp "$SCRIPT_DIR/utils/split_dataset.sh" /home/docker/split_dataset.sh
    minikube ssh -- "sudo bash /home/docker/split_dataset.sh" || {
        echo "ERROR: dataset split failed — the generators have nothing to read."
        exit 1
    }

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
    # The two images share no layers and no build context, so building and
    # loading them serially just adds their durations together.
    # The kafka-tcp-bridge image is no longer built: there is no Kafka in this
    # setup, the generators talk TCP straight to the workers.
    echo "Building images"
    (cd infra/latency-tracker && DOCKER_BUILDKIT=0 docker build -t nebula-rtracker:local .) &
    PID_RTRACKER=$!
    (cd infra/datagen_parallel && DOCKER_BUILDKIT=0 docker build -t nebula-datagen:local -f docker/Dockerfile .) &
    PID_DATAGEN=$!
    BUILD_FAILED=false
    for p in "$PID_RTRACKER" "$PID_DATAGEN"; do
        wait "$p" || BUILD_FAILED=true
    done
    [ "$BUILD_FAILED" = true ] && { echo "ERROR: at least one docker build failed."; exit 1; }

    minikube image load nebula-rtracker:local &
    minikube image load nebula-datagen:local &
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
# ---------------------------------------------------------------------------
echo "Deploying infrastructure..."
# Services must exist before the Deployments. The workers' Services are
# headless, so each name resolves to its own pod IP — that is what makes
# "nebula-worker-N:9090" usable as a data_address by the other workers.
kubectl apply -f k8s/NebulaWorkerService.yaml
kubectl apply -f k8s/NebulaWorkerDeployment.yaml
kubectl apply -f k8s/NebulaCLIDeployment.yaml
kubectl delete configmap/rtracker-config --ignore-not-found
kubectl delete configmap/nebula-datagen-config --ignore-not-found
kubectl apply -f k8s/NebulaDatagenConfig.yaml
# Idempotent; only actually needed on a freshly (re)created cluster, but
# --plot-pattern-out depends on it existing, so it is applied unconditionally
# rather than adding a first-run-only special case (mirrors luftdaten-flink).
kubectl apply -f k8s/NebulaDatagenService.yaml
kubectl apply -f k8s/RtrackerNebulaConfig.yaml
kubectl apply -f k8s/RtrackerNebulaDeployment.yaml
kubectl apply -f k8s/RtrackerNebulaService.yaml

# All INSTANCES workers must be Ready before the query is submitted: placement
# spans all of them, and a query submitted while worker-2 is still starting
# fails outright rather than degrading.
for i in $(seq 1 "$INSTANCES"); do
    kubectl rollout status "deployment/nebula-worker-${i}" --timeout=180s
done
kubectl rollout status deployment/nebula-cli --timeout=120s

# `rollout status` is NOT sufficient on its own. There is no readiness probe on
# the workers, so a pod counts as Ready the moment its container process is
# running -- which is well before NES has bound the data plane. Submitting into
# that window is not a graceful degradation: the first run of this topology
# failed with `nes-cli` reporting RESOURCE_EXHAUSTED (the real error was too
# large for gRPC trailing metadata), worker-1 logging "Receiver server has not
# been initialized yet", and both upstream workers dying with SIGSEGV.
#
# The workers also now wait for their own DNS name before starting at all (see
# k8s/NebulaWorkerDeployment.yaml), which widens that window further. So gate on
# the thing that actually matters: each worker listening on its data port.
echo "Waiting for every worker's data plane (:9090) to accept connections..."
for i in $(seq 1 "$INSTANCES"); do
    WORKER_UP=false
    for _ in $(seq 1 60); do
        if kubectl exec "deploy/nebula-worker-${i}" -- \
             sh -c 'cat /proc/net/tcp /proc/net/tcp6 2>/dev/null' 2>/dev/null \
             | awk 'NR>1 && $4=="0A" {split($2,a,":"); if (strtonum("0x" a[2])==9090) found=1} END{exit !found}'; then
            WORKER_UP=true
            break
        fi
        sleep 2
    done
    if [ "$WORKER_UP" != true ]; then
        echo "ERROR: nebula-worker-${i} never bound its data plane on :9090."
        kubectl logs "deploy/nebula-worker-${i}" --tail=20 2>&1 | head -20
        exit 1
    fi
    echo "  nebula-worker-${i}: data plane up"
done
if [ "${RESTART_WORKER_BETWEEN_QUERIES:-false}" = "true" ]; then
    for i in $(seq 1 "$INSTANCES"); do
        kubectl rollout restart "deployment/nebula-worker-${i}"
    done
    for i in $(seq 1 "$INSTANCES"); do
        kubectl rollout status "deployment/nebula-worker-${i}" --timeout=180s
    done
fi

(
    kubectl rollout restart deployment/rtracker-nebula
    kubectl rollout status deployment/rtracker-nebula --timeout=180s
) > /tmp/nes-rtracker-restart.log 2>&1 &
RTRACKER_PID=$!

# Barrier: exactly one rtracker pod must remain before the sink is allowed to
# connect. The Deployment uses strategy Recreate, but a terminating pod can
# still briefly back the Service, which would point the sink at a dying pod.
for _ in $(seq 1 30); do
    RTRACKER_PODS=$(kubectl get pod -l app=rtracker-nebula --no-headers 2>/dev/null | wc -l)
    [ "$RTRACKER_PODS" = "1" ] && break
    sleep 2
done

# kubectl rollout status only confirms pod readiness, not that kube-proxy has
# finished wiring the Service endpoint. Without this a query submitted right
# after the restart can hit "Connection refused" opening its sink.
RTRACKER_EP=""
for _ in $(seq 1 30); do
    RTRACKER_EP=$(kubectl get endpoints rtracker-nebula -o jsonpath='{.subsets[0].addresses[0].ip}' 2>/dev/null)
    [ -n "$RTRACKER_EP" ] && break
    sleep 1
done
[ -z "$RTRACKER_EP" ] && echo "WARNING: rtracker-nebula has no ready Service endpoint — the sink connection may fail."

# ...and a wired Service endpoint still does not mean rtracker is accepting.
# It has no readiness probe either, so the endpoint appears as soon as the
# container runs. A query whose sink opens in that window dies immediately with
#   failed to open a sink; Could not connect to: rtracker-nebula:9000.
#   Connection refused
# which is exactly how this run failed before the gate existed. NES opens the
# sink once, at query start, and does not retry.
# The pod name is re-resolved on EVERY attempt, and only Running pods are
# considered. Resolving it once before the rollout settles latched onto the
# terminating pod: every exec then failed against a pod that was going away, the
# name was never refreshed, and the gate burned its whole budget and failed the
# run even though the new rtracker came up fine seconds later.
RTRACKER_UP=false
RTRACKER_POD_NAME=""
for _ in $(seq 1 90); do
    RTRACKER_POD_NAME=$(kubectl get pod -l app=rtracker-nebula \
        --field-selector=status.phase=Running \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
    if [ -n "$RTRACKER_POD_NAME" ] && kubectl exec "$RTRACKER_POD_NAME" -- \
         sh -c 'cat /proc/net/tcp /proc/net/tcp6 2>/dev/null' 2>/dev/null \
         | awk 'NR>1 && $4=="0A" {split($2,a,":"); if (strtonum("0x" a[2])==9000) f=1} END{exit !f}'; then
        RTRACKER_UP=true
        break
    fi
    sleep 1
done
if [ "$RTRACKER_UP" != true ]; then
    echo "ERROR: rtracker-nebula is not accepting on :9000 — the sink would fail."
    kubectl get pods -l app=rtracker-nebula -o wide 2>&1 | head -5
    kubectl logs -l app=rtracker-nebula --tail=20 2>&1 | head -20
    exit 1
fi
echo "rtracker restarted (pods: ${RTRACKER_PODS:-?}, endpoint ${RTRACKER_EP:-none}, listening on :9000)."

# Measurement-hygiene check: the Flink side of the thesis shares this cluster.
CO_TENANTS=$(kubectl get pods -A --no-headers 2>/dev/null | grep -cE "luftdaten-job|flink-kubernetes-operator" || true)
if [ "${CO_TENANTS:-0}" -gt 0 ]; then
    echo "NOTE: $CO_TENANTS Flink-side pod(s) are running in this cluster during a NebulaStream measurement."
    echo "      Recorded in run metadata as co_tenant_pods. Use run_all_queries.sh --isolate to scale them to zero."
fi

PREP_DONE_EPOCH=$(date +%s)

# ---------------------------------------------------------------------------
# Load generation
#
# ORDER REVERSED vs the Kafka-era harness, which started the query first and
# the load second. That order is impossible here and the reason is structural:
#
#   * NES opens a TCP source once, at query start, and does not retry. The
#     generator's Service has no endpoints until its pod exists, and a
#     ClusterIP with no endpoints is REJECTED by kube-proxy, so the source gets
#     an instant ECONNREFUSED rather than a timeout that connect_timeout_seconds
#     could absorb. The query dies at once with
#       failed to open a source; Could not connect to: nebula-datagen-N:9090.
#       Connection refused
#   * Under Kafka this never happened, because the kafka-tcp-bridge pods were
#     long-lived and already listening before any query was submitted. Removing
#     the bridge removed that guarantee.
#
# So the generators are started first and the query is submitted only once all
# of them are accepting.
#
# That costs less than it looks like, because run_shared_generator() idles while
# nothing is attached:
#     if (hub.client_count() == 0 && !external_sink_enabled) { active = false; ... }
# and resets `bucket` and its pacing target on reactivation. So the schedule
# does not run down while the harness is still submitting -- but this is only
# true of the datagen_shared binary (see k8s/NebulaDatagenJob.yaml on why the
# other binary must not be used). The gap is still measured and reported as
# datagen_unconsumed_seconds, both because the generator's own `duration`
# deadline is wall-clock from process start and because a large value there is a
# useful signal that submission is unexpectedly slow.
# ---------------------------------------------------------------------------
echo "Starting $INSTANCES datagen jobs..."
kubectl delete job -l "$DATAGEN_POD_LABEL" --ignore-not-found
kubectl apply -f "$DATAGEN_JOB_YAML"
DATAGEN_APPLIED_EPOCH=$(date +%s)

# Every instance must be Running before the window opens. Waiting for only the
# first one would start the clock while another generator was still loading its
# CSV, so its share of the load would land outside the measured window and read
# as a throughput shortfall.
echo "Waiting for all $INSTANCES datagen pods to run..."
DATAGEN_PODS=()
for i in $(seq 1 "$INSTANCES"); do
    POD=""
    for _ in $(seq 1 120); do
        POD=$(kubectl get pod -l "job-name=nebula-datagen-run-${i}" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
        [ -n "$POD" ] && [ "$(kubectl get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null)" = "Running" ] && break
        sleep 1
    done
    [ -z "$POD" ] && { echo "ERROR: datagen pod for instance $i never appeared."; exit 1; }
    DATAGEN_PODS+=("$POD")
done
DATAGEN_RUNNING_EPOCH=$(date +%s)
echo "all $INSTANCES datagen pods running after $((DATAGEN_RUNNING_EPOCH - DATAGEN_APPLIED_EPOCH))s: ${DATAGEN_PODS[*]}"

DATAGEN_IMAGE_ID=$(kubectl get pod "${DATAGEN_PODS[0]}" -o jsonpath='{.status.containerStatuses[0].imageID}' 2>/dev/null || echo "unknown")

# Stream each generator's log to disk from here on, rather than reading it once
# at the end: the Jobs have ttlSecondsAfterFinished, so the pods are
# garbage-collected shortly after generation stops — well before the observation
# window closes — and a `kubectl logs` at the end captured nothing at all.
DATAGEN_LOG_PIDS=""
DATAGEN_LOGS=()
for i in $(seq 1 "$INSTANCES"); do
    LOG="$BENCHMARK_TIMELINE_DIR/datagen_${i}_${TIMESTAMP}.log"
    DATAGEN_LOGS+=("$LOG")
    # 200>&- : do NOT let this outlive run.sh holding the flock. Every child
    # inherits fd 200 (the lockfile) unless it is closed explicitly, and an
    # orphan that keeps it open makes every FUTURE run abort with "another
    # instance of run.sh is already running" even though none is. Observed with
    # the pattern-capture port-forward below, which wedged a whole suite.
    kubectl logs -f "${DATAGEN_PODS[$((i - 1))]}" --timestamps > "$LOG" 2>/dev/null 200>&- &
    DATAGEN_LOG_PIDS="$DATAGEN_LOG_PIDS $!"
done

# Each generator loads its ~1.26 GB split into memory BEFORE it binds its
# acceptor (read_csv runs to completion, then start_acceptor). Its stdout is
# buffered, so the log cannot be used as a readiness signal -- the listening
# socket is checked directly instead, inside each pod, so that polling does not
# itself open a client connection and consume part of the stream.
echo "Waiting for all $INSTANCES generators to finish loading and accept on :9090..."
for i in $(seq 1 "$INSTANCES"); do
    DG_UP=false
    for _ in $(seq 1 600); do
        if kubectl exec "${DATAGEN_PODS[$((i - 1))]}" -- \
             sh -c 'cat /proc/net/tcp /proc/net/tcp6 2>/dev/null' 2>/dev/null \
             | awk 'NR>1 && $4=="0A" {split($2,a,":"); if (strtonum("0x" a[2])==9090) f=1} END{exit !f}'; then
            DG_UP=true
            break
        fi
        sleep 1
    done
    if [ "$DG_UP" != true ]; then
        echo "ERROR: datagen instance $i never bound :9090 (CSV load failed?)."
        kubectl logs "${DATAGEN_PODS[$((i - 1))]}" --tail=20 2>/dev/null || true
        exit 1
    fi
done
DATAGEN_ACCEPTING_EPOCH=$(date +%s)
DATAGEN_LOAD_SECONDS=$((DATAGEN_ACCEPTING_EPOCH - DATAGEN_RUNNING_EPOCH))
echo "all generators accepting after ${DATAGEN_LOAD_SECONDS}s of CSV loading."

# ---------------------------------------------------------------------------
# Deploy the queries under test -- immediately, because the generators are
# already running (see the ordering note above).
#
# One INDEPENDENT query per worker, not one distributed query. See the header of
# the query file for why: a single query spanning the workers would place the
# filter above the union on the sink worker and leave the other workers doing no
# work at all. Correctness of this shape rests on the dataset being partitioned
# by the queries' grouping key -- utils/split_dataset.sh partitions by
# sensor_id, and every stateful query groups by sensor_id.
#
# The committed query file is a TEMPLATE written for instance 1; each instance's
# copy is produced by rewriting the "-1" suffix of the worker and generator
# service names. Generating them instead of committing N near-identical files
# keeps one source of truth -- N copies would drift the moment someone edits a
# predicate in only one of them.
# ---------------------------------------------------------------------------
# The query file is ONE distributed query spanning every worker (N logical
# sources, an explicit N-branch UNION, `downstream:` links). It is submitted as
# a single query, so there is exactly one query id to track and one sink.
#
# This replaced an earlier arrangement that instantiated the file once per
# worker and submitted N independent queries. That was only ever a workaround
# for NES placing the filter on the sink worker; the explicit UNION makes each
# worker filter its own data inside one query, which is both closer to what the
# system is meant to do and simpler to reason about here.
QUERY_IDS=()
QUERY_FILES_REMOTE=("/catalog/${QUERY_FILE}")

echo "Submitting query $QUERY_FILE (one distributed query across $INSTANCES workers)..."
RAW_OUT=$(kubectl exec deploy/nebula-cli -- nes-cli -t "/catalog/${QUERY_FILE}" start)
echo "$RAW_OUT"
# Docs show `{"query_id": "..."}` but the tt-tcp-sink build prints the bare id
# on its own line — try JSON first, then fall back to the last non-empty line.
QUERY_ID=$(echo "$RAW_OUT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["query_id"])' 2>/dev/null || true)
[ -z "$QUERY_ID" ] && QUERY_ID=$(echo "$RAW_OUT" | grep -oP '"query_id"\s*:\s*"\K[^"]+' || true)
[ -z "$QUERY_ID" ] && QUERY_ID=$(echo "$RAW_OUT" | awk 'NF{line=$0} END{print line}')
[ -z "$QUERY_ID" ] && { echo "ERROR: could not parse query_id from nes-cli output above."; exit 1; }
QUERY_IDS=("$QUERY_ID")
echo "Query id: $QUERY_ID"
QUERY_READY_EPOCH=$(date +%s)
DATAGEN_UNCONSUMED_SECONDS=$((QUERY_READY_EPOCH - DATAGEN_ACCEPTING_EPOCH))
echo "Generators ran unconsumed for ${DATAGEN_UNCONSUMED_SECONDS}s before the queries connected."

start_timeline_logging
start_resource_logging

# `nes-cli start` returning only means a query was accepted, not that it is
# still alive: the source and the sink are opened asynchronously afterwards and
# either failing puts the query straight into Failed. Without this check the
# harness sat for the full 600s readiness budget waiting for a first record from
# a query that had already died, then reported a timeout rather than the actual
# error -- which is exactly what happened before this was added.
#
# The check iterates the ids actually submitted rather than a 1..INSTANCES
# range: this is one distributed query, so there is one id, and a fixed range
# would call `status` twice with an empty id and quietly learn nothing.
sleep 5
QUERY_FAILED=false
for idx in "${!QUERY_IDS[@]}"; do
    QSTATUS=$(kubectl exec deploy/nebula-cli -- nes-cli -t "${QUERY_FILES_REMOTE[$idx]}" status "${QUERY_IDS[$idx]}" 2>/dev/null \
        | python3 -c "
import json,sys
try:
    d=json.load(sys.stdin)
except Exception:
    print(''); raise SystemExit
print(';'.join(sorted({e.get('query_status','') for e in d if e.get('query_status')})))
print('\n'.join(e['error'] for e in d if e.get('error')))
" 2>/dev/null || echo "")
    if printf '%s' "$QSTATUS" | head -1 | grep -q "Failed"; then
        echo "ERROR: query ${QUERY_IDS[$idx]} failed immediately after submission:"
        printf '%s\n' "$QSTATUS" | tail -n +2 | head -20
        QUERY_FAILED=true
    fi
done
if [ "$QUERY_FAILED" = true ]; then
    exit 1
fi

echo "Waiting for the first record to reach the sink..."
RTRACKER_POD=$(kubectl get pod -l app=rtracker-nebula -o jsonpath='{.items[0].metadata.name}')
PRODUCTION_START_EPOCH=""
for _ in $(seq 1 300); do
    SIZE=$(kubectl exec "$RTRACKER_POD" -- stat -c %s /app/latency-logs/latency_output.log 2>/dev/null || echo 0)
    if [ "${SIZE:-0}" -gt 0 ]; then
        PRODUCTION_START_EPOCH=$(date +%s)
        break
    fi
    sleep 2
done
if [ -z "$PRODUCTION_START_EPOCH" ]; then
    echo "ERROR: no records reached the sink within 600s of the datagen pods starting."
    for pod in "${DATAGEN_PODS[@]}"; do
        echo "--- $pod ---"; kubectl logs "$pod" --tail=20 2>/dev/null || true
    done
    for i in $(seq 1 "$INSTANCES"); do
        echo "--- nebula-worker-${i} ---"
        kubectl logs "deploy/nebula-worker-${i}" --tail=20 2>/dev/null || true
    done
    exit 1
fi
PRODUCTION_START_TIME=$(iso_now)
FIRST_RECORD_LAG_SECONDS=$((PRODUCTION_START_EPOCH - QUERY_READY_EPOCH))
echo "First record observed ${FIRST_RECORD_LAG_SECONDS}s after the query was submitted."
echo "Measurement window: ${OBSERVE_SECONDS}s starting now."

# ---------------------------------------------------------------------------
# Optional: capture the burst pattern as actually produced. Runs in the
# background, concurrently with the observe/drain window below, against
# instance PATTERN_INSTANCE's TCP stream. All instances run the identical schedule,
# so one is representative. One period is enough to show a full
# burst/baseline/silent-tail cycle; +30s covers the port-forward's own
# connection setup so the capture doesn't miss the very start of a period.
#
# NOTE: unlike the Kafka-era version of this harness, the capture is NO LONGER
# free. Back then it read a TCP broadcast that nothing else used, while the
# engine consumed Kafka. Now the worker reads that very same TCP stream, so the
# capture adds a second client to the generator's SharedClientHub and every
# batch is serialised and sent twice. Leave --plot-pattern-out off for runs
# whose throughput numbers matter, or accept that the instance being captured
# carries extra send-side work the other two do not.
#
# Ported from luftdaten-flink/run.sh, including a fix discovered there: the
# readiness gate above does not prove the generator's TCP acceptor is bound
# yet -- it runs on a separate thread, so there is a real startup race. A bare
# `/dev/tcp` probe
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
    PATTERN_CAPTURE_SECONDS=$(( DATAGEN_PERIOD_MS / 1000 + 30 ))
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
        # 200>&- : see the note on the datagen log streamers. This is the
        # process that was actually caught holding the lock after its run died.
        kubectl port-forward "svc/nebula-datagen-${PATTERN_INSTANCE}" "${PATTERN_LOCAL_PORT}:9090" \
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
            > /tmp/nes-pattern-plot.log 2>&1 &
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
# log. `kubectl wait --for=condition=complete job/nebula-datagen-run-N` is NOT
# usable for this: the Job only completes at duration + CSV-load, well after
# the last record is consumed.
# ---------------------------------------------------------------------------
RTRACKER_POD=$(kubectl get pod -l app=rtracker-nebula -o jsonpath='{.items[0].metadata.name}')
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-240}
LOG_STABLE_SECONDS=${LOG_STABLE_SECONDS:-45}
echo "Waiting for output to stop (log stable for ${LOG_STABLE_SECONDS}s, timeout ${DRAIN_TIMEOUT}s)..."
DRAIN_START=$(date +%s)
DRAINED=false
LAST_SIZE=-1
STABLE_SINCE=$(date +%s)
while [ $(( $(date +%s) - DRAIN_START )) -lt "$DRAIN_TIMEOUT" ]; do
    SIZE=$(kubectl exec "$RTRACKER_POD" -- stat -c %s /app/latency-logs/latency_output.log 2>/dev/null || echo "$LAST_SIZE")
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

# No broker to read authoritative "records produced" off of in TCP mode, so
# this counts what actually reached the sink instead. It is a different
# quantity than the old Kafka-topic-offset count (post-filter output, not raw
# generated records) -- see EXPECTED_RECORDS above for the generator's own
# schedule.
# `kubectl exec POD -- wc -l < FILE` does NOT do what it looks like: the
# redirection is applied by the LOCAL shell, so wc reads a host path that does
# not exist, gets empty stdin, and reports 0. Every run reported
# "no records reached the sink" while the latency log held millions of rows.
# The redirection has to happen inside the container.
TOTAL_PRODUCED=$(kubectl exec "$RTRACKER_POD" -- sh -c 'wc -l < /app/latency-logs/latency_output.log' 2>/dev/null | tr -d '[:space:]' || echo 0)
: "${TOTAL_PRODUCED:=0}"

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

echo "Collecting datagen logs..."
for pid in ${DATAGEN_LOG_PIDS:-}; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
done
DATAGEN_LOG_PIDS=""
for i in $(seq 1 "$INSTANCES"); do
    LOG="${DATAGEN_LOGS[$((i - 1))]}"
    if [ -s "$LOG" ]; then
        echo "  datagen $i log: $(wc -l < "$LOG") lines"
        grep -E "Schedule:|Accounting:|error|Error|LOST" "$LOG" | tail -3 || true
    else
        echo "  WARNING: datagen $i log is empty — that generator's own record counts are not available."
    fi
done

echo "Collecting worker logs..."
# Without these there is no way after the fact to tell whether a short latency
# trace means the query stopped, a worker died, or a generator went quiet. All
# INSTANCES are captured separately: in this topology a failure on worker-2 or
# worker-3 (a dropped network sink, a source that never connected) shows up
# only as missing volume at worker-1's sink, so worker-1's log alone cannot
# explain a short run.
for i in $(seq 1 "$INSTANCES"); do
    kubectl logs "deploy/nebula-worker-${i}" --tail=-1 \
        > "$BENCHMARK_TIMELINE_DIR/nebula-worker-${i}.log" 2>&1 || \
        echo "  WARNING: could not capture nebula-worker-${i} logs."
done
kubectl get pods -o wide > "$BENCHMARK_TIMELINE_DIR/pods_at_end.txt" 2>&1 || true
WORKER_RESTARTS=$(kubectl get pod -l "$WORKER_POD_LABEL" \
    -o jsonpath='{range .items[*]}{.status.containerStatuses[0].restartCount}{"+"}{end}' 2>/dev/null \
    | awk -F'+' '{s=0; for(i=1;i<=NF;i++) s+=$i; print s+0}' || echo "null")

echo "Collecting results..."
# Only latency_output.log — timestamped_tuples.log is rtracker's internal spool
# (~0.95x the size of the latency log) that nothing in this repo ever reads.
kubectl cp "$RTRACKER_POD":/app/latency-logs/latency_output.log "$LATENCY_DIR/latency_output.log"

PY=venv/bin/python3
[ -x "$PY" ] || PY=python3

"$PY" ./latency-plotter.py --summary \
    "$LATENCY_DIR/latency_output.log" \
    -o "$PLOTS_DIR/latency_plot_${TIMESTAMP}.png" || true

# Captured before stopping, because the stop loop clears QUERY_IDS and the
# metadata block below is written afterwards -- which is why an earlier run
# recorded "query_ids": [""].
QUERY_IDS_RECORDED=("${QUERY_IDS[@]}")
echo "Stopping ${#QUERY_IDS[@]} quer(y/ies)..."
for idx in "${!QUERY_IDS[@]}"; do
    kubectl exec deploy/nebula-cli -- nes-cli \
        -t "${QUERY_FILES_REMOTE[$idx]}" stop "${QUERY_IDS[$idx]}" >/dev/null 2>&1 \
        && echo "  stopped ${QUERY_IDS[$idx]}" \
        || echo "  WARNING: could not stop ${QUERY_IDS[$idx]}"
done
QUERY_IDS=()
QUERY_ID=""
kubectl delete job -l "$DATAGEN_POD_LABEL" --ignore-not-found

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
  "datagen_unconsumed_seconds": ${DATAGEN_UNCONSUMED_SECONDS:-null},
  "first_record_lag_seconds": ${FIRST_RECORD_LAG_SECONDS:-null},

  "production_start_utc": "$PRODUCTION_START_TIME",
  "production_start_epoch": $PRODUCTION_START_EPOCH,
  "observe_seconds_requested": $OBSERVE_SECONDS,
  "measured_window_seconds": $MEASURED_WINDOW,
  "drain_seconds": $DRAIN_SECONDS,
  "drained": $DRAINED,
  "nebula_worker_restart_count": ${WORKER_RESTARTS:-null},

  "topology": {
    "workers": $INSTANCES,
    "datagen_instances": $INSTANCES,
    "shape": "distributed: one query, $INSTANCES logical sources + explicit UNION; SELECTION+PROJECTION placed on every worker, UnionWith+SINK on worker-1",
    "query_ids": [$(printf '"%s",' "${QUERY_IDS_RECORDED[@]}" | sed 's/,$//')],
    "partition_key": "sensor_id",
    "grouping_key_matches_partition_key": true
  },

  "datagen": {
    "instances": $INSTANCES,
    "data_rate_per_period_per_instance": $DATAGEN_DATA_RATE,
    "data_rate_per_period_total": $DATAGEN_DATA_RATE_TOTAL,
    "period_ms": $DATAGEN_PERIOD_MS,
    "duration_seconds": $DATAGEN_DURATION,
    "burst_fraction": ${DATAGEN_FRACTION:-null},
    "burst_distribution": ${DATAGEN_DISTRIBUTION:-null},
    "expected_records_per_instance": $EXPECTED_RECORDS_PER_INSTANCE,
    "expected_records": $EXPECTED_RECORDS,
    "sink_records_output": ${TOTAL_PRODUCED:-null},
    "expected_silent_tail_seconds_per_period": ${SILENT_SECONDS:-null},
    "dataset_rows": $DATASET_ROWS,
    "dataset_split": "by sensor_id, whole sensors balanced greedily across $INSTANCES parts (utils/split_dataset.sh)",
    "dataset_part_rows": [$(printf '%s\n' "$SPLIT_MANIFEST" | awk 'NF && $1 !~ /^#/ {printf "%s%s", (n++?",":""), $2}')],
    "dataset_part_sensors": [$(printf '%s\n' "$SPLIT_MANIFEST" | awk 'NF && $1 !~ /^#/ {printf "%s%s", (n++?",":""), $3}')],
    "dataset_wrapped": $(printf '%s\n' "$SPLIT_MANIFEST" | awk -v e="$EXPECTED_RECORDS_PER_INSTANCE" 'NF && $1 !~ /^#/ && e > $2 {w=1} END{print (w?"true":"false")}')
  },

  "co_tenant_pods": ${CO_TENANTS:-0}
}
EOF
echo "Metadata saved: $METADATA_FILE"

# sink_records_output is post-filter (only rows passing the query's WHERE
# clause reach RESULTS), so it is NOT comparable to expected_records the way
# the old Kafka-topic-offset count was -- there is no broker to read a raw
# "records produced" count off of in TCP mode. This just reports what arrived.
if [ -n "${TOTAL_PRODUCED:-}" ] && [ "$TOTAL_PRODUCED" -gt 0 ]; then
    echo "Sink output: $TOTAL_PRODUCED records (of $EXPECTED_RECORDS generated; the rest were filtered out by the query)."
else
    echo "  !! WARNING: no records reached the sink -- rtracker's latency log is empty."
fi

# Snapshot the exact configuration this run used, so a result directory is
# self-describing and does not depend on the repo still being at that commit.
CONFIG_SNAPSHOT="${RUN_DIR:-.}/config_snapshot"
mkdir -p "$CONFIG_SNAPSHOT"
cp "$DATAGEN_CONFIG_YAML" "$DATAGEN_JOB_YAML" \
   k8s/RtrackerNebulaConfig.yaml \
   k8s/NebulaWorkerDeployment.yaml k8s/NebulaWorkerService.yaml \
   k8s/NebulaDatagenService.yaml utils/split_dataset.sh \
   "queries/$QUERY_FILE" .env "$CONFIG_SNAPSHOT/" 2>/dev/null || true

echo "Done."
