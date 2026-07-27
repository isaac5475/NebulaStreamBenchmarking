FROM python:3.12-slim

RUN pip install --no-cache-dir confluent-kafka==2.6.1

COPY kafka_tcp_bridge.py /app/kafka_tcp_bridge.py

ENTRYPOINT ["python", "/app/kafka_tcp_bridge.py"]
