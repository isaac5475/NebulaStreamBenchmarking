import os
import re
import signal
import socket
import sys
import threading
import time

from confluent_kafka import Consumer, OFFSET_BEGINNING, TopicPartition

BROKERS = os.environ.get("KAFKA_BROKERS", "my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "bid")
TCP_PORT = int(os.environ.get("TCP_PORT", "9100"))
TUPLE_DELIMITER = os.environ.get("TUPLE_DELIMITER", "\n").encode()

# enable.auto.commit is off (see consumer config below), so nothing commits
# offsets on its own. Without periodic commits, `kafka-consumer-groups.sh
# --describe` has no committed offset to report and this group looks
# perpetually empty to any external lag monitor. These commits are purely
# for that external visibility -- they don't affect the hardcoded
# OFFSET_BEGINNING reassignment on (re)start below.
COMMIT_INTERVAL_MESSAGES = int(os.environ.get("COMMIT_INTERVAL_MESSAGES", "200"))
COMMIT_INTERVAL_SECONDS = float(os.environ.get("COMMIT_INTERVAL_SECONDS", "2.0"))

# Touched once the consumer is assigned and the listening socket is up, and
# probed with `exec: test -f`. A tcpSocket readiness probe cannot be used here:
# every probe would open a connection, accept_loop would treat it as the new
# client and close the real NES connection, and the data path would be torn
# down on the probe interval.
READY_FILE = os.environ.get("READY_FILE", "/tmp/kafka-tcp-bridge-ready")
# Distinguishes one bridge SET from another when several run side by side, one
# per concurrent query. A bridge serves exactly one TCP client (see accept_loop:
# a second connection replaces the first), so concurrent queries cannot share a
# set -- each needs its own. Without this the group id derived from the
# partition alone would collide across sets: every set's partition-0 bridge
# would commit offsets into the same group, making Kafka-side consumer telemetry
# meaningless. Assignment is manual and always starts at OFFSET_BEGINNING, so
# the collision does not change what is read, only what is reported.
BRIDGE_SET = os.environ.get("BRIDGE_SET", "")

_conn_lock = threading.Lock()
_conn = None


def resolve_partition():
    explicit = os.environ.get("KAFKA_PARTITION")
    if explicit is not None:
        return int(explicit)
    hostname = socket.gethostname()
    match = re.search(r"-(\d+)$", hostname)
    if not match:
        raise RuntimeError(f"cannot derive partition from hostname '{hostname}'; set KAFKA_PARTITION")
    return int(match.group(1))


def accept_loop(server):
    global _conn
    while True:
        conn, addr = server.accept()
        print(f"client connected: {addr}", flush=True)
        with _conn_lock:
            if _conn is not None:
                _conn.close()
            _conn = conn


def main():
    partition = resolve_partition()

    # Python is PID 1 in this container, so the default SIGTERM disposition
    # does not apply and the process would ignore termination entirely --
    # every pod delete then burned the full grace period before SIGKILL.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": (f"kafka-tcp-bridge-{BRIDGE_SET}-partition-{partition}"
                     if BRIDGE_SET else f"kafka-tcp-bridge-partition-{partition}"),
        "enable.auto.commit": False,
    })
    tp = TopicPartition(TOPIC, partition, OFFSET_BEGINNING)
    consumer.assign([tp])

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", TCP_PORT))
    server.listen(1)
    print(f"bridging kafka topic={TOPIC} partition={partition} brokers={BROKERS} -> tcp:{TCP_PORT}", flush=True)

    threading.Thread(target=accept_loop, args=(server,), daemon=True).start()

    with open(READY_FILE, "w") as handle:
        handle.write(str(partition))

    global _conn
    uncommitted = 0
    dropped = 0
    last_commit_time = time.monotonic()
    last_idle_report = 0.0
    try:
        while True:
            # Do not consume while there is no client. The previous loop polled
            # regardless, threw the message away when _conn was None, and
            # committed the offset anyway -- so data that never reached
            # NebulaStream was reported as consumed, consumer lag stayed near
            # zero, and the loss was invisible in every timeline CSV. Holding
            # off instead leaves the backlog visible as real lag.
            with _conn_lock:
                have_client = _conn is not None
            if not have_client:
                now = time.monotonic()
                if now - last_idle_report >= 10:
                    print(f"no TCP client attached; not consuming (dropped so far: {dropped})",
                          flush=True)
                    last_idle_report = now
                time.sleep(0.05)
                continue

            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"consumer error: {msg.error()}", file=sys.stderr, flush=True)
                continue

            with _conn_lock:
                conn = _conn
            if conn is None:
                # Client vanished between the check and the poll; the message is
                # lost, so say so rather than committing over it.
                dropped += 1
                print(f"dropped 1 message (client disappeared mid-poll); total {dropped}",
                      file=sys.stderr, flush=True)
                continue

            try:
                conn.sendall(msg.value().rstrip(TUPLE_DELIMITER) + TUPLE_DELIMITER)
            except (BrokenPipeError, ConnectionResetError):
                with _conn_lock:
                    if _conn is conn:
                        _conn = None
                dropped += 1
                print(f"client disconnected; total dropped {dropped}", file=sys.stderr, flush=True)
                continue

            uncommitted += 1
            now = time.monotonic()
            if uncommitted >= COMMIT_INTERVAL_MESSAGES or now - last_commit_time >= COMMIT_INTERVAL_SECONDS:
                consumer.commit(asynchronous=True)
                uncommitted = 0
                last_commit_time = now
    finally:
        try:
            os.unlink(READY_FILE)
        except OSError:
            pass
        consumer.close()


if __name__ == "__main__":
    main()
