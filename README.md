## Kubernetes deployment (NebulaStream)

As an alternative to the Docker Compose stack, NebulaStream components can be run
in a Kubernetes cluster (tested with Minikube). The manifests live under `k8s/`:

- `k8s/NebulaWorkerDeployment.yaml` — the NES worker (equivalent to the `worker` service in compose), sized to 4096Mi memory / 4 CPU cores
- `k8s/NebulaWorkerService.yaml` — exposes the worker so it's reachable by its DNS name (`nebula-worker` — *not* `worker` as in compose, see Notes) from other pods
- `k8s/NebulaCLIDeployment.yaml` — the long-running `nes-cli` container (equivalent to the `nes-cli` service in compose), used to submit queries via `kubectl exec`
- `k8s/KafkaCluster.yaml` — Strimzi `Kafka`/`KafkaNodePool` in the `kafka` namespace (adapted from `luftdaten-flink/k8s/kafka.yaml`; requires the Strimzi operator to be installed first)
- `k8s/KafkaTopic.yaml` — the `bid` topic, 8 partitions (adapted from `luftdaten-flink/k8s/topic.yaml`)
- `k8s/KafkaTcpBridge.yaml` / `k8s/KafkaTcpBridgeService.yaml` — an 8-replica `StatefulSet` + headless `Service` bridging Kafka to NES. NES has no native Kafka source (only `TCP`, `File`, `Generator` are compiled into the worker), so each replica consumes exactly one partition (via its pod ordinal) and re-serves it as a TCP stream at `kafka-tcp-bridge-<n>.kafka-tcp-bridge.kafka.svc.cluster.local:9100`, which a query's `physical` source list then connects to like any other TCP source. Bridge implementation: `bridge/kafka_tcp_bridge.py`, built via `bridge/Dockerfile` into the `kafka-tcp-bridge:local` image referenced by the StatefulSet.

### Prerequisites

- A running Kubernetes cluster (e.g. `minikube start`)
- `kubectl` configured against that cluster
- Query/topology YAML files available under the path referenced by the `queries` volume in `NebulaWorkerDeployment.yaml` and `NebulaCLIDeployment.yaml` (adjust the `hostPath` to your environment before applying)

### Deploy the Service before the Deployment

The worker binds its gRPC endpoint to its own Service DNS name, so the Service
must exist first — otherwise the worker pod will crash on startup with a DNS
resolution error:

```bash
kubectl apply -f k8s/NebulaWorkerService.yaml
kubectl apply -f k8s/NebulaWorkerDeployment.yaml
kubectl apply -f k8s/NebulaCLIDeployment.yaml
```

### Wait for the pods to be ready

```bash
kubectl rollout status deployment/nebula-worker --timeout=60s
kubectl rollout status deployment/nebula-cli --timeout=60s
kubectl get pods -l 'app in (nebula-worker,nebula-cli)'
```

### Execute the query

Same as the Compose setup, but through `kubectl exec` instead of `docker exec`.
The topology/query file doubles as both `-t` argument and the thing being
started — there's no separate `-i`/`register` flag (that's stale from an
older CLI version):

```bash
kubectl exec deploy/nebula-cli -- nes-cli -t /catalog/DailyTemperatureBME280StreamJobDataGen.yaml start
```

This prints a query id (e.g. `swift_friesian`). Check on it or stop it with:

```bash
kubectl exec deploy/nebula-cli -- nes-cli -t /catalog/DailyTemperatureBME280StreamJobDataGen.yaml status <query-id>
kubectl exec deploy/nebula-cli -- nes-cli -t /catalog/DailyTemperatureBME280StreamJobDataGen.yaml stop <query-id>
```

### Check worker logs

```bash
kubectl logs deploy/nebula-worker -f
```

### Tear down

```bash
kubectl delete -f k8s/NebulaCLIDeployment.yaml
kubectl delete -f k8s/NebulaWorkerDeployment.yaml
kubectl delete -f k8s/NebulaWorkerService.yaml
```

### Notes

- Unlike Docker Compose, where `hostname: worker` lets the container resolve
  its own name automatically, the Kubernetes worker relies on `--grpc=0.0.0.0:8080`
  to bind on all interfaces; the `nebula-worker` Service is what makes it reachable
  under that DNS name for *other* pods, not for binding itself. All query files
  under `queries/` were written for compose (`worker:8080`, `datagen-nebula`,
  `rtracker-nebula`) and have been updated to use the real in-cluster Service
  names (`nebula-worker:8080`, `datagen`) — if you add a new query file, use
  `nebula-worker`/`datagen`, not the compose aliases, or it'll fail with a DNS
  lookup error. `rtracker-nebula` (the latency-tracker TCP sink used by Q1–Q5
  and the DailyTemperature query) has no k8s equivalent yet — those queries'
  sinks won't resolve in-cluster until a latency-tracker Service is deployed.
- If you re-create the cluster (e.g. `minikube delete`), remember to reapply
  all three manifests — nothing here persists across cluster recreation.
- The Kafka/bridge stack (`KafkaCluster.yaml`, `KafkaTopic.yaml`, `KafkaTcpBridge.yaml`,
  `KafkaTcpBridgeService.yaml`) has been applied and verified end-to-end on Minikube:
  Strimzi operator + Kafka cluster + 8 bridge replicas + worker all running together,
  with `datagen` writing to the `bid` topic and `queries/Q1KafkaBridgeTest.yaml`
  (Q1's AQI-hazard filter, reading through all 8 bridge partitions, sinking to a
  file) consuming it correctly. One bug was found and fixed in the process:
  `bridge/kafka_tcp_bridge.py` was appending its own tuple delimiter (`\n`) after
  `msg.value()`, but datagen's Kafka messages already end in `\n` — the resulting
  blank line between records made NES's CSV parser fail ("parsed 1 vs 18 schema
  fields"). The bridge now strips any existing trailing delimiter before
  re-appending one.