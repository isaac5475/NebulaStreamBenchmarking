#!/usr/bin/env python3
"""Generate the numbered k8s manifests for an N-worker NebulaStream topology.

    utils/make_topology.py --instances 4 --total-cpu-m 4000 --total-memory-mi 4096

Writes, from the committed 3-instance manifests used as templates:

    k8s/NebulaWorkerDeployment.yaml    N Deployments, resources = total / N
    k8s/NebulaWorkerService.yaml       N headless Services
    k8s/NebulaDatagenService.yaml      N Services, one per generator
    k8s/NebulaDatagenConfig.yaml       N config-<i>.yaml blocks, data_<i-1>.csv

WHY A GENERATOR
Everything else in the distributed setup is already parameterised by instance
count -- utils/make_distributed_query.py takes --instances, and
utils/split_dataset.sh drives every loop off a single PARTS constant. Only these
four manifests hardcode the numbers, in 22 places across the four files, which
is what makes changing the worker count a manual editing job rather than a
parameter. A partition-count study (2, 3, 4 workers) needs it to be a parameter.

THE RESOURCE BUDGET IS THE POINT
Per-worker resources are total/N, not a fixed size. Three workers at 4 CPU each
measure "three big workers beat one"; three workers sharing the budget of one
measure what splitting the same machine actually costs. --total-cpu-m and
--total-memory-mi default to the single-worker allocation (4000m / 4096Mi) that
the flink TaskManager also uses, so every topology in the study spends the same
budget.

The merging asymmetry this exists to expose: worker-1 runs its own branch AND
the UnionWith AND the sink, while workers 2..N run only a branch and a network
sink. Raising N adds an input to that union while shrinking worker-1's share of
the budget, so the merge node is squeezed from both sides at once.

Run --check to verify a generated file matches what is on disk (used to confirm
the generator reproduces the committed 3-instance manifests exactly).
"""
import argparse
import re
import sys
from pathlib import Path

K8S = Path(__file__).resolve().parent.parent / "k8s"

WORKER_DEPLOYMENT = K8S / "NebulaWorkerDeployment.yaml"
WORKER_SERVICE = K8S / "NebulaWorkerService.yaml"
DATAGEN_SERVICE = K8S / "NebulaDatagenService.yaml"
DATAGEN_CONFIG = K8S / "NebulaDatagenConfig.yaml"


def split_docs(text):
    """Leading comment block, then each YAML document.

    The first document is NOT '---'-prefixed in these files -- it follows the
    header comment directly -- so splitting on '---' alone puts the comment and
    document 1 in the same chunk and yields one document too few. The header
    ends where the first `apiVersion:` begins.
    """
    parts = text.split("\n---\n")
    first = parts[0]
    m = re.search(r"^apiVersion:", first, re.M)
    if not m:
        raise SystemExit("could not find the first document's apiVersion:")
    return first[: m.start()], [first[m.start():]] + parts[1:]


def renumber(block, i):
    """Rewrite every instance number in one templated document to `i`."""
    block = re.sub(r"nebula-worker-\d+", f"nebula-worker-{i}", block)
    block = re.sub(r"nebula-datagen-\d+", f"nebula-datagen-{i}", block)
    block = re.sub(r'instance:\s*"\d+"', f'instance: "{i}"', block)
    return block


def set_resources(block, cpu_m, mem_mi):
    block = re.sub(r'cpu:\s*"[^"]*"', f'cpu: "{cpu_m}m"', block)
    block = re.sub(r'memory:\s*"[^"]*"', f'memory: "{mem_mi}Mi"', block)
    return block


def build_numbered(path, instances, cpu_m=None, mem_mi=None):
    head, docs = split_docs(path.read_text())
    if not docs:
        raise SystemExit(f"{path}: expected at least one '---' document to use as a template")
    template = docs[0]
    blocks = []
    for i in range(1, instances + 1):
        block = renumber(template, i)
        if cpu_m is not None:
            block = set_resources(block, cpu_m, mem_mi)
        blocks.append(block)
    # The header is followed directly by document 1, with no separator -- only
    # documents 2..N are '---'-prefixed.
    return head + "\n---\n".join(blocks)


def build_datagen_config(path, instances):
    """Rebuild the ConfigMap with one config-<i>.yaml block per instance.

    Each block is block 1 with its dataset partition renumbered: instance i
    reads data_<i-1>.csv, the naming utils/split_dataset.sh writes.

    The blocks are located by line rather than by one big regex. `kind:` also
    appears in the ConfigMap's own header above `data:`, so anchoring the tail
    on the first `^kind:` swallowed the whole file and appended a second copy
    of it.
    """
    lines = path.read_text().splitlines(keepends=True)
    starts = [i for i, l in enumerate(lines) if re.match(r"^  config-\d+\.yaml: \|\s*$", l)]
    if not starts:
        raise SystemExit(f"{path}: no 'config-<n>.yaml: |' blocks found")
    # The data section ends at the first column-0 line after the last block,
    # or at end of file.
    after = next((i for i in range(starts[-1] + 1, len(lines))
                  if lines[i].strip() and not lines[i][0].isspace()), len(lines))
    head = "".join(lines[: starts[0]])
    body = "".join(lines[starts[0] + 1 : (starts[1] if len(starts) > 1 else after)])
    tail = "".join(lines[after:])
    blocks = []
    for i in range(1, instances + 1):
        b = re.sub(r'file:\s*"data/data_\d+\.csv"', f'file: "data/data_{i - 1}.csv"', body)
        blocks.append(f"  config-{i}.yaml: |\n{b}")
    return head + "".join(blocks) + tail


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--instances", type=int, required=True)
    ap.add_argument("--total-cpu-m", type=int, default=4000,
                    help="total CPU budget in millicores, split across the workers (default 4000)")
    ap.add_argument("--total-memory-mi", type=int, default=4096,
                    help="total memory budget in MiB, split across the workers (default 4096)")
    ap.add_argument("--check", action="store_true",
                    help="compare against what is on disk instead of writing")
    args = ap.parse_args()

    if args.instances < 1:
        raise SystemExit("--instances must be >= 1")
    cpu_m = args.total_cpu_m // args.instances
    mem_mi = args.total_memory_mi // args.instances
    print(f"{args.instances} workers, {cpu_m}m CPU and {mem_mi}Mi each "
          f"({cpu_m * args.instances}m / {mem_mi * args.instances}Mi total)")

    generated = {
        WORKER_DEPLOYMENT: build_numbered(WORKER_DEPLOYMENT, args.instances, cpu_m, mem_mi),
        WORKER_SERVICE: build_numbered(WORKER_SERVICE, args.instances),
        DATAGEN_SERVICE: build_numbered(DATAGEN_SERVICE, args.instances),
        DATAGEN_CONFIG: build_datagen_config(DATAGEN_CONFIG, args.instances),
    }

    failed = False
    for path, text in generated.items():
        # Exactly one trailing newline: joining on '---' drops the final one and
        # the ConfigMap builder adds an extra, and a one-byte difference is
        # enough to make --check report a mismatch that is not one.
        text = text.rstrip("\n") + "\n"
        if args.check:
            same = path.read_text() == text
            print(f"  {'match ' if same else 'DIFFER'} {path.name}")
            failed |= not same
        else:
            path.write_text(text)
            print(f"  wrote {path.name}")

    if not args.check:
        print("\nStill to do by hand, because they depend on the data rather than the count:")
        print(f"  utils/split_dataset.sh   set PARTS={args.instances} and re-split")
        print( "  k8s/NebulaDatagenConfig.yaml  set data_rate from the SMALLEST partition,")
        print( "                                so no instance wraps its CSV mid-run")
        print(f"  utils/make_distributed_query.py queries/<Q>.yaml --instances {args.instances}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
