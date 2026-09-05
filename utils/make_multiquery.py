#!/usr/bin/env python3
"""Generate the per-query fan-out for the concurrent multi-query suite.

    utils/make_multiquery.py --queries Q1,Q2,Q3,Q4,Q5 [--partitions 8] [--check]

Writes into k8s/multiquery/ and queries/multiquery/, one set per query:

    KafkaTcpBridge-<slug>.yaml    a StatefulSet of <partitions> bridges + Service
    RtrackerNebula-<slug>.yaml    a Deployment + Service + ConfigMap
    queries/multiquery/<Q>.yaml   the query, wired to its own bridges and sink

WHY EACH QUERY NEEDS ITS OWN BRIDGES
bridge/kafka_tcp_bridge.py serves exactly ONE TCP client: accept_loop replaces
the current connection on every accept, so a second query connecting to a bridge
silently steals the first query's data source. Concurrent queries therefore
cannot share a bridge set. Each set gets BRIDGE_SET=<slug> so its consumer group
ids do not collide with another set's -- assignment is manual and always starts
at OFFSET_BEGINNING, so a collision would not change what is read, only make the
Kafka-side telemetry meaningless.

The consequence is worth stating in results: N concurrent queries read the topic
N times, exactly as N Flink jobs with N consumer groups would. The two systems
amplify identically, so a cloud-vs-edge comparison here is not confounded by one
of them sharing a source and the other not.

WHY EACH QUERY NEEDS ITS OWN RTRACKER
rtracker writes one latency_output.log and computes latency from the last two
comma-separated fields of whatever arrives. Five queries into one sink yields one
interleaved log with no query label, and per-query latency cannot be recovered
afterwards. Separate sinks also remove the shared-mutex bottleneck (rtracker
serialises every write), which would otherwise dominate the measurement and hide
whatever the concurrency actually costs.

Ports are assigned from PORT_BASE upward, one per query, so the sinks do not
contend for a single listener either.
"""
import argparse
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
K8S = ROOT / "k8s"
OUT_K8S = K8S / "multiquery"
OUT_QUERIES = ROOT / "queries" / "multiquery"

BRIDGE_TEMPLATE = K8S / "KafkaTcpBridge.yaml"
BRIDGE_SVC_TEMPLATE = K8S / "KafkaTcpBridgeService.yaml"
RTRACKER_DEPLOY = K8S / "RtrackerNebulaDeployment.yaml"
RTRACKER_SVC = K8S / "RtrackerNebulaService.yaml"
RTRACKER_CFG = K8S / "RtrackerNebulaConfig.yaml"

# Sink ports: one listener per query. 9000 is the single-query default and is
# kept for the first query so a one-query run of this suite is byte-comparable
# with the existing baselines.
PORT_BASE = 9000


def slug(query_name):
    """Q3TumblingWindowMapSPS30 -> q3. Kubernetes names must be lowercase."""
    m = re.match(r"(Q\d+)", query_name)
    if not m:
        raise SystemExit(f"cannot derive a slug from {query_name!r}")
    return m.group(1).lower()


def rename(text, mapping):
    for old, new in mapping.items():
        text = re.sub(rf"\b{re.escape(old)}\b", new, text)
    return text


def build_bridge(sl, partitions):
    text = BRIDGE_TEMPLATE.read_text() + "\n---\n" + BRIDGE_SVC_TEMPLATE.read_text()
    text = rename(text, {"kafka-tcp-bridge": f"kafka-tcp-bridge-{sl}"})
    # rename() matches on a word boundary, which also caught the IMAGE
    # reference: `image: kafka-tcp-bridge:local` became
    # `kafka-tcp-bridge-q1:local`, an image that does not exist, and all 16
    # bridge pods sat in ImagePullBackOff. The image is one shared build for
    # every set -- only the Kubernetes object names are per-set.
    text = re.sub(rf"image:\s*kafka-tcp-bridge-{re.escape(sl)}:",
                  "image: kafka-tcp-bridge:", text)
    text = re.sub(r"replicas:\s*\d+", f"replicas: {partitions}", text)
    # BRIDGE_SET keeps this set's consumer group ids distinct from every other
    # set's. Injected next to KAFKA_TOPIC, which every bridge container defines.
    # A function replacement, not a template string: an f-string with \" in it
    # writes LITERAL backslashes into the YAML, so BRIDGE_SET became \"q1\"
    # and every group id would have carried the escapes.
    def inject(m):
        indent = m.group(2)
        # READY_FILE as well as BRIDGE_SET: rename() rewrites the readiness
        # probe's path (kafka-tcp-bridge-ready -> kafka-tcp-bridge-q1-ready)
        # because it matches on a word boundary, but the container writes
        # READY_FILE's default and the probe then never passes -- 0/8 Ready
        # forever, with the bridge itself perfectly healthy. Setting the env var
        # makes the container write the path the probe actually checks.
        return (f'\n{indent}- name: BRIDGE_SET\n{indent}  value: "{sl}"'
                f'\n{indent}- name: READY_FILE'
                f'\n{indent}  value: "/tmp/kafka-tcp-bridge-{sl}-ready"{m.group(1)}')

    text = re.sub(r"(\n(\s+)- name: KAFKA_TOPIC\n)", inject, text, count=1)
    return text.rstrip("\n") + "\n"


def build_rtracker(sl, port):
    text = "\n---\n".join(
        p.read_text().rstrip("\n") for p in (RTRACKER_CFG, RTRACKER_DEPLOY, RTRACKER_SVC)
    )
    text = rename(text, {
        "rtracker-nebula": f"rtracker-nebula-{sl}",
        "rtracker-config": f"rtracker-config-{sl}",
    })
    # Same image hazard as the bridge: the build is shared, the object names
    # are not.
    text = re.sub(rf"image:\s*nebula-rtracker-{re.escape(sl)}:",
                  "image: nebula-rtracker:", text)
    # Distinct listener AND distinct log file: the log path is what makes the
    # per-query latency separable after the run.
    # Case-INSENSITIVE and covering every spelling. The first version used a
    # lowercase "port:" pattern, which rewrote `port:` but skipped
    # `targetPort:`; the Service then accepted on 9002 and forwarded to 9000
    # where nothing listened, and the query died with "Connection refused"
    # against an endpoint that was demonstrably Ready. Q1 masked it entirely,
    # because its port IS 9000 and the mismatch is invisible there.
    text = re.sub(r"(?i)(\btarget[Pp]ort|\bcontainer[Pp]ort|\bport):\s*9000",
                  lambda m: f"{m.group(1)}: {port}", text)
    text = text.replace("/app/latency-logs/latency_output.log",
                        f"/app/latency-logs/latency_output_{sl}.log")
    return text.rstrip("\n") + "\n"


def build_query(query_name, sl, port, partitions):
    src = (ROOT / "queries" / f"{query_name}.yaml").read_text()
    # Sources: this query's own bridge set.
    src = src.replace("kafka-tcp-bridge-", f"kafka-tcp-bridge-{sl}-")
    src = re.sub(r"kafka-tcp-bridge\.kafka", f"kafka-tcp-bridge-{sl}.kafka", src)
    # Sink: this query's own rtracker and port.
    src = re.sub(r"socket_host:\s*rtracker-nebula\b",
                 f"socket_host: rtracker-nebula-{sl}", src)
    src = re.sub(r"socket_port:\s*9000", f"socket_port: {port}", src)
    header = (
        f"# {query_name} — concurrent multi-query variant.\n"
        f"#\n"
        f"# GENERATED by utils/make_multiquery.py. Reads its OWN bridge set\n"
        f"# (kafka-tcp-bridge-{sl}-0..{partitions - 1}) and writes to its OWN sink\n"
        f"# (rtracker-nebula-{sl}:{port}), because a bridge serves one TCP client and\n"
        f"# one rtracker log cannot be split back into per-query latency.\n"
        f"#\n"
    )
    return header + src


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--queries", required=True,
                    help="comma-separated query file basenames, without .yaml")
    ap.add_argument("--partitions", type=int, default=8)
    ap.add_argument("--check", action="store_true",
                    help="report differences instead of writing")
    args = ap.parse_args()

    names = [q.strip() for q in args.queries.split(",") if q.strip()]
    OUT_K8S.mkdir(parents=True, exist_ok=True)
    OUT_QUERIES.mkdir(parents=True, exist_ok=True)

    generated = {}
    for i, name in enumerate(names):
        sl = slug(name)
        port = PORT_BASE + i
        generated[OUT_K8S / f"KafkaTcpBridge-{sl}.yaml"] = build_bridge(sl, args.partitions)
        generated[OUT_K8S / f"RtrackerNebula-{sl}.yaml"] = build_rtracker(sl, port)
        generated[OUT_QUERIES / f"{name}.yaml"] = build_query(name, sl, port, args.partitions)
        print(f"  {name}: bridges kafka-tcp-bridge-{sl}-0..{args.partitions - 1}, "
              f"sink rtracker-nebula-{sl}:{port}")

    failed = False
    for path, text in generated.items():
        if args.check:
            same = path.exists() and path.read_text() == text
            print(f"  {'match ' if same else 'DIFFER'} {path.relative_to(ROOT)}")
            failed |= not same
        else:
            path.write_text(text)

    if args.check:
        raise SystemExit(1 if failed else 0)

    total_pods = len(names) * args.partitions + len(names)
    print(f"\nwrote {len(generated)} files: {len(names)} bridge sets "
          f"({len(names) * args.partitions} pods) + {len(names)} rtrackers "
          f"= {total_pods} pods for the suite.")


if __name__ == "__main__":
    main()
