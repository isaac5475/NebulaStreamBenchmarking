import os
import re
import socket
import sys
import threading

from confluent_kafka import Consumer, OFFSET_BEGINNING, TopicPartition

BROKERS = os.environ.get("KAFKA_BROKERS", "my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "bid")
TCP_PORT = int(os.environ.get("TCP_PORT", "9100"))
TUPLE_DELIMITER = os.environ.get("TUPLE_DELIMITER", "\n").encode()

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

    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": f"kafka-tcp-bridge-partition-{partition}",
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

    global _conn
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"consumer error: {msg.error()}", file=sys.stderr, flush=True)
                continue
            with _conn_lock:
                conn = _conn
            if conn is None:
                continue
            try:
                conn.sendall(msg.value().rstrip(TUPLE_DELIMITER) + TUPLE_DELIMITER)
            except (BrokenPipeError, ConnectionResetError):
                with _conn_lock:
                    if _conn is conn:
                        _conn = None
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
