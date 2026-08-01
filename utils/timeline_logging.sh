#!/bin/bash
# utils/timeline_logging.sh
#
# Provides start_timeline_logging / stop_timeline_logging for capturing a
# combined benchmark timeline: Kafka consumer lag for each of the 8
# kafka-tcp-bridge replicas, and live Kubernetes events for the nebula-worker
# pod, both written with matching UTC timestamps into one CSV so they can be
# correlated after the run. Adapted from luftdaten-flink's
# utils/timeline_logging.sh -- see below for what differs and why.
#
# Usage (from run.sh):
#   source ./utils/timeline_logging.sh
#   start_timeline_logging   # sets TIMELINE_OUTPUT, KAFKA_LOG_PID,
#                             # KUBECTL_EVENTS_PID, WORKER_LOG_PID
#   ...
#   stop_timeline_logging    # kills all three, closes fd 3
#
# Required variables (set these before calling start_timeline_logging,
# typically in .env or at the top of run.sh):
#   KAFKA_BROKER_POD       broker pod name (e.g. "my-cluster-dual-role-0")
#   KAFKA_NAMESPACE        namespace the broker pod lives in (e.g. "kafka")
#   KAFKA_POLL_INTERVAL    seconds between lag polls (e.g. 2)
#   KAFKA_EXEC_TIMEOUT     seconds before `kubectl exec` is given up on (e.g. 3)
#   WORKER_POD_LABEL       label selector for the nebula-worker pod (e.g. "app=nebula-worker")

start_timeline_logging() {
    # Honour BENCHMARK_TIMELINE_DIR so run.sh --run-dir puts every artifact of a
    # run in that run's own directory. Same variable name and same timestamped
    # filename as luftdaten-flink/utils/timeline_logging.sh, so a result
    # directory from either system has the same shape.
    local outdir="${BENCHMARK_TIMELINE_DIR:-benchmark_timeline}"
    mkdir -p "$outdir"
    TIMELINE_OUTPUT="$outdir/$(date +%Y%m%d_%H%M%S).csv"
    echo "timestamp,event_type,partition,current_offset,log_end_offset,lag,detail" > "$TIMELINE_OUTPUT"

    echo "Starting benchmark timeline logging -> $TIMELINE_OUTPUT"

    # --- Kafka per-partition lag polling ---
    #
    # Unlike flink (one Kafka consumer group shared across all partitions),
    # each kafka-tcp-bridge replica runs its own consumer with its own group
    # id ("kafka-tcp-bridge-partition-<N>", assigned exactly one partition --
    # see bridge/kafka_tcp_bridge.py). So instead of `--describe --group
    # <name>`, poll `--describe --all-groups` once per tick and filter for
    # rows whose GROUP column matches the bridge's naming convention. The
    # standard kafka-consumer-groups.sh column layout is
    # GROUP,TOPIC,PARTITION,CURRENT-OFFSET,LOG-END-OFFSET,LAG,... regardless
    # of --group vs --all-groups, so $1/$3/$4/$5/$6 below line up the same
    # way flink's script already relies on for $3/$4/$5/$6.
    (
        # set -e is inherited from the parent script into this subshell.
        # Without disabling it here, the very first failed `kubectl exec`
        # (e.g. because the bridge groups haven't committed yet right after
        # startup) would silently kill this entire loop before it ever
        # writes a row.
        set +e
        # This subshell inherits run.sh's flock fd (200) by default. If
        # run.sh is ever killed before reaching stop_timeline_logging (e.g.
        # Ctrl+C, dropped SSH session), this loop would otherwise become an
        # orphan that keeps the lock held forever, even though no process
        # named run.sh is left running -- close it immediately so that can't
        # happen.
        exec 200>&- 2>/dev/null
        while true; do
            TS=$(date -u '+%Y-%m-%dT%H:%M:%S.%3NZ')

            # -k 2 forces SIGKILL 2s after SIGTERM if kubectl doesn't exit
            # on its own — without it, `timeout` can hang past its own
            # deadline on an unresponsive kubectl.
            RAW=$(timeout -k 2 "$KAFKA_EXEC_TIMEOUT" kubectl exec "$KAFKA_BROKER_POD" -n "$KAFKA_NAMESPACE" -- \
                bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
                --describe --all-groups 2>/dev/null)

            if [ -z "$RAW" ]; then
                echo "${TS},kafka_lag,NA,NA,NA,NA," >> "$TIMELINE_OUTPUT"
            else
                # $1 must match the bridge's group-naming convention, and $3
                # must be numeric (guards against the table header row or an
                # error message being parsed as if it were a real data row).
                echo "$RAW" | awk -v ts="$TS" '
                    $1 ~ /^kafka-tcp-bridge-partition-[0-9]+$/ && $3 ~ /^[0-9]+$/ {
                        printf "%s,kafka_lag,%s,%s,%s,%s,\n", ts, $3, $4, $5, $6
                    }
                ' >> "$TIMELINE_OUTPUT"
            fi

            sleep "$KAFKA_POLL_INTERVAL"
        done
    ) &
    KAFKA_LOG_PID=$!

    # --- nebula-worker pod events ---
    #
    # NES has no operator/CRD layer like Flink's FlinkDeployment, so there's
    # no job-lifecycle state machine to watch. The closest useful signal is
    # plain Kubernetes events scoped to the worker pod itself (restarts,
    # OOMKills, scheduling issues). Resolved fresh on every
    # start_timeline_logging call (i.e. once per run.sh invocation, not once
    # per run_all_jobs.sh invocation) so a pod recreated between iterations
    # doesn't silently leave this watch pointed at a stale/gone pod name.
    WORKER_POD=$(kubectl get pod -l "${WORKER_POD_LABEL:-app=nebula-worker}" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)

    if [ -z "$WORKER_POD" ]; then
        echo "WARNING: could not resolve nebula-worker pod name -- worker pod events will not be logged this run."
        WORKER_LOG_PID=""
        KUBECTL_EVENTS_PID=""
    else
        # `cmd1 | cmd2 &` only lets $! capture the PID of cmd2 (the last stage) —
        # cmd1 (kubectl get events --watch) would keep running as an untracked
        # orphan even after cmd2 is killed. Process substitution lets us capture
        # both PIDs explicitly so both can be terminated on stop.
        exec 3< <(exec 200>&- 2>/dev/null; kubectl get events --watch \
            --field-selector involvedObject.name="${WORKER_POD}",involvedObject.kind=Pod \
            -o custom-columns=TIME:.lastTimestamp,REASON:.reason,MESSAGE:.message --no-headers)
        KUBECTL_EVENTS_PID=$!

        (
            set +e
            exec 200>&- 2>/dev/null
            while read -r line <&3; do
                TS=$(date -u '+%Y-%m-%dT%H:%M:%S.%3NZ')
                ESCAPED_LINE=$(echo "$line" | sed 's/"/""/g')
                echo "${TS},worker_pod_event,,,,,\"${ESCAPED_LINE}\"" >> "$TIMELINE_OUTPUT"
            done
        ) &
        WORKER_LOG_PID=$!
    fi

    echo "Timeline logging PIDs: kafka=$KAFKA_LOG_PID kubectl_events=$KUBECTL_EVENTS_PID worker_reader=$WORKER_LOG_PID"
}

stop_timeline_logging() {
    echo "Stopping timeline logging..."
    # Terminate all tracked processes: the kafka-lag polling loop, the raw
    # `kubectl get events --watch` process, and the while-read consumer of it.
    kill "$KAFKA_LOG_PID" "$KUBECTL_EVENTS_PID" "$WORKER_LOG_PID" 2>/dev/null || true

    # Give them a moment to exit cleanly, then force-kill anything still
    # alive — avoids the script hanging indefinitely if a kubectl process
    # ignores SIGTERM.
    sleep 2
    kill -9 "$KAFKA_LOG_PID" "$KUBECTL_EVENTS_PID" "$WORKER_LOG_PID" 2>/dev/null || true

    exec 3<&- 2>/dev/null || true  # close the process-substitution fd
    echo "Timeline saved: $TIMELINE_OUTPUT"
}
