#!/bin/bash
# utils/split_dataset.sh — runs ON THE MINIKUBE NODE, not on the host.
#
# Splits /home/docker/dataset/data.csv into three files by SENSOR ID, so each
# generator instance serves a disjoint set of sensors:
#
#   data_0.csv -> instance 1 -> nebula-datagen-1 -> nebula-worker-1
#   data_1.csv -> instance 2 -> nebula-datagen-2 -> nebula-worker-2
#   data_2.csv -> instance 3 -> nebula-datagen-3 -> nebula-worker-3
#
# WHY BY SENSOR, NOT BY ROW
# The partitioning key must match the queries' grouping key, and every stateful
# query in queries/ groups by sensor_id:
#   Q3: GROUP BY sensor_id WINDOW TUMBLING (timestampParsed, SIZE 1 MINUTE)
#   Q4: GROUP BY sensor_id WINDOW SLIDING  (timestampParsed, SIZE 10 MINUTES, ...)
#   Q5: GROUP BY sensor_id WINDOW SLIDING  (timestampParsed, SIZE 1 HOUR, ...)
# Partitioning by sensor_id puts every reading of a given sensor on exactly one
# worker, so that worker sees the COMPLETE contents of every window for its
# sensors and needs no cross-worker merge. The union of the three workers'
# outputs then equals what one worker produced over the whole dataset --
# exactly. Same reason Flink requires keyBy(sensor_id) before a keyed window.
#
# Splitting by ROW instead scatters one sensor's readings across all three
# workers, so each emits a PARTIAL average for the same window; for AVG those
# cannot be merged back afterwards. Row-splitting is only safe when a single
# downstream operator reduces all three streams (the fan-in topology).
#
# WHY NOT sensor_id % 3
# Measured on this dataset, plain modulo is badly skewed:
#   bucket 0: 11,672,983   bucket 1: 7,257,214   bucket 2: 11,334,815
# Bucket 1 holds fewer rows than a generator emits, so its instance would WRAP
# its file -- event time jumps ~2 years backwards mid-run and every windowed
# result after that point is silently wrong. That is the exact failure this
# partitioning exists to avoid.
#
# So sensors are assigned greedily instead: largest sensor first, each into the
# currently-least-full part (ties broken by sensor id, so the result is
# deterministic and reproducible). With 241 sensors, the largest of which is
# 4.8% of the data, that balances to within ~28 rows across the three parts.
#
# Idempotent: skips the work when the parts already exist and are newer than the
# source. Pass --force to rebuild them anyway.
set -euo pipefail

DATASET_DIR="${DATASET_DIR:-/home/docker/dataset}"
SRC="$DATASET_DIR/data.csv"
PARTS=3
MANIFEST="$DATASET_DIR/split_manifest.txt"
SENSOR_MAP="$DATASET_DIR/split_sensor_map.txt"
FORCE=false
[ "${1:-}" = "--force" ] && FORCE=true

[ -f "$SRC" ] || { echo "ERROR: $SRC not found on this node."; exit 1; }

up_to_date=true
for i in $(seq 0 $((PARTS - 1))); do
    if [ ! -s "$DATASET_DIR/data_${i}.csv" ] || [ "$DATASET_DIR/data_${i}.csv" -ot "$SRC" ]; then
        up_to_date=false
    fi
done
[ -s "$MANIFEST" ] || up_to_date=false

if [ "$up_to_date" = true ] && [ "$FORCE" = false ]; then
    echo "Split dataset already present and newer than data.csv; skipping."
    cat "$MANIFEST"
    exit 0
fi

# Free space check before writing ~3.7 GB. A silent ENOSPC partway through would
# leave three truncated CSVs that still look valid to the generator.
SRC_KB=$(du -k "$SRC" | cut -f1)
AVAIL_KB=$(df -Pk "$DATASET_DIR" | awk 'NR==2{print $4}')
if [ "$AVAIL_KB" -lt "$((SRC_KB + 1048576))" ]; then
    echo "ERROR: not enough free space to split."
    echo "       need ~$((SRC_KB / 1024)) MB + 1 GB margin, have $((AVAIL_KB / 1024)) MB."
    exit 1
fi

# --- pass 1: how many rows does each sensor have? --------------------------
echo "Pass 1/2: counting rows per sensor..."
awk -F',' 'NR > 1 { c[$1 + 0]++ } END { for (k in c) printf "%d %d\n", k, c[k] }' "$SRC" \
    > "$DATASET_DIR/.sensor_counts.tmp"

# --- assign sensors to parts, largest first, into the least-full part ------
# Sorted by count descending, then sensor id ascending, so the assignment is a
# pure function of the data and reruns produce byte-identical parts.
sort -k2,2nr -k1,1n "$DATASET_DIR/.sensor_counts.tmp" \
  | awk -v parts="$PARTS" '
    {
        best = 0
        for (i = 1; i < parts; i++) if (load[i] < load[best]) best = i
        load[best] += $2
        printf "%d %d %d\n", $1, best, $2
    }
    END {
        for (i = 0; i < parts; i++) printf "PART %d %d\n", i, load[i] > "/dev/stderr"
    }
' > "$SENSOR_MAP" 2> "$DATASET_DIR/.part_loads.tmp"

# --- pass 2: write the rows ------------------------------------------------
# Temp files moved into place at the end, so an interrupted run cannot leave a
# partial data_N.csv that the next run would treat as complete.
#
# Line 1 of the source is copied into every part. data.csv has no real header
# (its first line is already a data row) but read_csv() unconditionally discards
# the first line of whatever it opens, so that row was being dropped before this
# split existed too. Copying it into each part keeps it in the slot read_csv()
# throws away, so the set of rows actually served is unchanged.
echo "Pass 2/2: writing $PARTS parts..."
awk -F',' -v dir="$DATASET_DIR" -v parts="$PARTS" -v mapfile="$SENSOR_MAP" '
    BEGIN {
        while ((getline line < mapfile) > 0) {
            split(line, f, " ")
            part[f[1] + 0] = f[2] + 0
        }
        close(mapfile)
    }
    NR == 1 {
        for (i = 0; i < parts; i++) print > (dir "/.data_" i ".csv.tmp")
        next
    }
    {
        print > (dir "/.data_" part[$1 + 0] ".csv.tmp")
    }
' "$SRC"

for i in $(seq 0 $((PARTS - 1))); do
    mv "$DATASET_DIR/.data_${i}.csv.tmp" "$DATASET_DIR/data_${i}.csv"
    chmod 0644 "$DATASET_DIR/data_${i}.csv"
done
rm -f "$DATASET_DIR/.sensor_counts.tmp" "$DATASET_DIR/.part_loads.tmp"

# --- manifest --------------------------------------------------------------
# run.sh reads this to preflight each instance against ITS OWN part, because
# the parts are not equal and an aggregate check would hide one instance
# wrapping. Row counts here EXCLUDE the copied first line, i.e. they are the
# number of rows the generator will actually serve.
{
    echo "# part rows sensors   (rows exclude the discarded first line)"
    for i in $(seq 0 $((PARTS - 1))); do
        lines=$(wc -l < "$DATASET_DIR/data_${i}.csv")
        sensors=$(awk -v p="$i" '$2 == p' "$SENSOR_MAP" | wc -l)
        echo "$i $((lines - 1)) $sensors"
    done
} > "$MANIFEST"

echo "Done."
cat "$MANIFEST"
