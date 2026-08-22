#!/bin/bash
# utils/timeline_logging.sh
#
# Provides start_timeline_logging / stop_timeline_logging for capturing a
# benchmark timeline: live Kubernetes events for every nebula-worker pod,
# written with UTC timestamps into one CSV so they can be correlated with the
# latency log after the run. Adapted from luftdaten-flink's
# utils/timeline_logging.sh -- see below for what differs and why.
#
# The Kafka consumer-lag poller this file used to run is GONE, along with
# Kafka itself: the generators now feed the workers over plain TCP, so there is
# no broker to ask and no lag series to record. It was not merely useless after
# that change, it was harmful -- with KAFKA_POLL_INTERVAL unset, its
# `sleep "$KAFKA_POLL_INTERVAL"` failed instantly on every iteration and the
# loop spun as fast as the CPU allowed, appending an "NA" row each time, for
# the entire duration of the measurement it was supposed to be observing.
#
# Usage (from run.sh):
#   source ./utils/timeline_logging.sh
#   start_timeline_logging   # sets TIMELINE_OUTPUT, KUBECTL_EVENTS_PIDS,
#                            # WORKER_LOG_PIDS
#   ...
#   stop_timeline_logging    # kills the watches, closes their fds
#
# Required variables (set these before calling start_timeline_logging,
# typically in .env or at the top of run.sh):
#   WORKER_POD_LABEL       label selector matching ALL worker pods
#                          (e.g. "app=nebula-worker")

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

    # --- nebula-worker pod events ---
    #
    # NES has no operator/CRD layer like Flink's FlinkDeployment, so there's
    # no job-lifecycle state machine to watch. The closest useful signal is
    # plain Kubernetes events scoped to the worker pods themselves (restarts,
    # OOMKills, scheduling issues). Resolved fresh on every
    # start_timeline_logging call (i.e. once per run.sh invocation, not once
    # per run_all_jobs.sh invocation) so a pod recreated between iterations
    # doesn't silently leave this watch pointed at a stale/gone pod name.
    #
    # EVERY matching pod is watched, not just .items[0]. With one worker that
    # distinction did not exist; now a run can be ruined by an OOMKill on
    # worker-3 while worker-1 (whichever the API happened to list first) stays
    # perfectly healthy, and watching only one of them would leave no trace of
    # why the volume at the sink dropped.
    WORKER_PODS=$(kubectl get pod -l "${WORKER_POD_LABEL:-app=nebula-worker}" \
        -o jsonpath='{range .items[*]}{.metadata.name}{" "}{end}' 2>/dev/null)

    KUBECTL_EVENTS_PIDS=""
    WORKER_LOG_PIDS=""
    TIMELINE_FDS=""

    if [ -z "$WORKER_PODS" ]; then
        echo "WARNING: could not resolve any nebula-worker pod -- worker pod events will not be logged this run."
    else
        # fd 3 is taken by nothing else here, but one fd per pod is needed, so
        # they are allocated from 3 upward and remembered for stop.
        local fd=3
        for pod in $WORKER_PODS; do
            # `cmd1 | cmd2 &` only lets $! capture the PID of cmd2 (the last
            # stage) — cmd1 (kubectl get events --watch) would keep running as
            # an untracked orphan even after cmd2 is killed. Process
            # substitution lets us capture both PIDs explicitly so both can be
            # terminated on stop.
            eval "exec ${fd}< <(exec 200>&- 2>/dev/null; kubectl get events --watch \
                --field-selector involvedObject.name=\"${pod}\",involvedObject.kind=Pod \
                -o custom-columns=TIME:.lastTimestamp,REASON:.reason,MESSAGE:.message --no-headers)"
            KUBECTL_EVENTS_PIDS="$KUBECTL_EVENTS_PIDS $!"
            TIMELINE_FDS="$TIMELINE_FDS $fd"

            (
                # set -e is inherited from the parent script into this
                # subshell; without disabling it a single malformed line would
                # kill the watch silently.
                set +e
                # This subshell inherits run.sh's flock fd (200) by default. If
                # run.sh is ever killed before reaching stop_timeline_logging
                # (e.g. Ctrl+C, dropped SSH session), this loop would otherwise
                # become an orphan that keeps the lock held forever, even
                # though no process named run.sh is left running -- close it
                # immediately so that can't happen.
                exec 200>&- 2>/dev/null
                while read -r line <&"$fd"; do
                    TS=$(date -u '+%Y-%m-%dT%H:%M:%S.%3NZ')
                    ESCAPED_LINE=$(echo "$line" | sed 's/"/""/g')
                    echo "${TS},worker_pod_event,,,,,\"${pod}: ${ESCAPED_LINE}\"" >> "$TIMELINE_OUTPUT"
                done
            ) &
            WORKER_LOG_PIDS="$WORKER_LOG_PIDS $!"
            fd=$((fd + 1))
        done
    fi

    echo "Timeline logging: watching $(echo "$WORKER_PODS" | wc -w) worker pod(s);"
    echo "  kubectl_events PIDs:${KUBECTL_EVENTS_PIDS:- none}  reader PIDs:${WORKER_LOG_PIDS:- none}"
}

stop_timeline_logging() {
    echo "Stopping timeline logging..."
    # Terminate all tracked processes: for each watched pod, the raw
    # `kubectl get events --watch` process and the while-read consumer of it.
    for pid in ${KUBECTL_EVENTS_PIDS:-} ${WORKER_LOG_PIDS:-}; do
        kill "$pid" 2>/dev/null || true
    done

    # Give them a moment to exit cleanly, then force-kill anything still
    # alive — avoids the script hanging indefinitely if a kubectl process
    # ignores SIGTERM.
    sleep 2
    for pid in ${KUBECTL_EVENTS_PIDS:-} ${WORKER_LOG_PIDS:-}; do
        kill -9 "$pid" 2>/dev/null || true
    done

    # Close every process-substitution fd that was opened.
    for fd in ${TIMELINE_FDS:-}; do
        eval "exec ${fd}<&- 2>/dev/null" || true
    done

    KUBECTL_EVENTS_PIDS=""
    WORKER_LOG_PIDS=""
    TIMELINE_FDS=""
    echo "Timeline saved: $TIMELINE_OUTPUT"
}
