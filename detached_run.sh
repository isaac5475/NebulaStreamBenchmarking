#!/bin/bash
# detached_run.sh — wrapper so a benchmark run survives the terminal closing.
#
# run.sh is a foreground script: started from an interactive shell it dies with
# SIGHUP when that terminal goes away, halfway through a 13-minute measurement,
# leaving the datagen Jobs running and the queries attached (its cleanup trap
# does fire on SIGTERM, but not reliably on a hangup mid-kubectl).
#
# Launch this with:
#   setsid nohup ./detached_run.sh <run-dir-name> > /dev/null 2>&1 &
# so it gets its own session and process group and is reparented to init.
#
# It writes three things into the run directory, so the run can be checked on
# later without needing the session that started it:
#   run.log     full run.sh output
#   STATUS      RUNNING while in flight, then DONE or FAILED:<exit code>
#   SUMMARY.txt the numbers worth reading first
set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

QUERY="${QUERY:-Q1AQIHazardLevelStatelessFilterSPS30.yaml}"
RUN_NAME="${1:-q1_scaleout_$(date +%Y%m%d_%H%M%S)}"
RUN_DIR="$SCRIPT_DIR/benchmark_results/$RUN_NAME"

mkdir -p "$RUN_DIR"
echo "RUNNING since $(date -u +%Y-%m-%dT%H:%M:%SZ)" > "$RUN_DIR/STATUS"

{
    echo "=== detached run ==="
    echo "started : $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "query   : $QUERY"
    echo "run dir : $RUN_DIR"
    echo "pid     : $$"
    echo
} > "$RUN_DIR/run.log"

./run.sh --query "$QUERY" --skip-build --run-dir "$RUN_DIR" >> "$RUN_DIR/run.log" 2>&1
RC=$?

if [ "$RC" -eq 0 ]; then
    echo "DONE at $(date -u +%Y-%m-%dT%H:%M:%SZ)" > "$RUN_DIR/STATUS"
else
    echo "FAILED:$RC at $(date -u +%Y-%m-%dT%H:%M:%SZ)" > "$RUN_DIR/STATUS"
fi

# --- summary -------------------------------------------------------------
# Written by the run itself so that whoever opens the directory later does not
# have to re-derive whether the run is usable. The coverage span is the check
# that matters: a run whose data covers far less than the generator's duration
# is not a valid benchmark no matter how good its latency numbers look.
{
    echo "=== $RUN_NAME ==="
    echo "status : $(cat "$RUN_DIR/STATUS")"
    echo
    tr '\r' '\n' < "$RUN_DIR/run.log" \
        | grep -aE "instance [0-9]+ ->|instance [0-9]+:|generators accepting|unconsumed|First record observed|Output stopped|Sink output|Wall clock total|latency :|Parsed|WARNING|ERROR" \
        | grep -avE "^\[#*\.*\]" || true
    echo
    PY="$SCRIPT_DIR/venv/bin/python3"; [ -x "$PY" ] || PY=python3
    "$PY" - "$RUN_DIR" <<'PYEOF' 2>/dev/null || echo "(coverage check unavailable)"
import sys, os, gzip, glob, json, datetime
d = sys.argv[1]
p = os.path.join(d, "latency_output.log")
op = open
if not os.path.exists(p):
    p += ".gz"; op = gzip.open
try:
    first = last = None; n = 0
    with op(p, "rt") as f:
        for line in f:
            line = line.strip()
            if not line: continue
            if first is None: first = line
            last = line; n += 1
    a = int(first.split(",")[-1]); b = int(last.split(",")[-1])
    print(f"rows            : {n:,}")
    print(f"coverage span   : {(b-a)/1000:.1f}s")
    md = json.load(open(sorted(glob.glob(os.path.join(d, "run_metadata", "*.json")))[-1]))
    gen = md["datagen"]["expected_records"]
    dur = md["datagen"]["duration_seconds"]
    print(f"generator dur   : {dur}s   -> coverage {100*((b-a)/1000)/dur:.1f}% of configured load")
    print(f"generated       : {gen:,}   selectivity {100*n/gen:.2f}%")
    print(f"drained         : {md['drained']}   wrapped: {md['datagen']['dataset_wrapped']}   worker restarts: {md['nebula_worker_restart_count']}")
    print(f"query ids       : {md['topology'].get('query_ids')}")
    ok = md["drained"] and not md["datagen"]["dataset_wrapped"] and ((b-a)/1000) > 0.9*dur
    print()
    print("VERDICT         : " + ("VALID - covers the full configured load" if ok
          else "SUSPECT - check coverage span, wrap flag and drain above"))
except Exception as e:
    print(f"(could not summarise: {e})")
PYEOF
} > "$RUN_DIR/SUMMARY.txt" 2>&1

exit "$RC"
