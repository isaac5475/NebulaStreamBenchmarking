## Bachelor thesis artifacts

This repository is the NebulaStream side of the thesis comparing Apache Flink and NebulaStream under
bursty load. The Flink side is [luftdaten-flink](https://github.com/isaac5475/luftdaten-flink).

**Code.** Each thesis setup ran from its own branch. Each run records its commit in
`run_metadata/*.json`:

| setup | branch | commits |
|---|---|---|
| NES-Single (one worker, fed from Kafka through `bridge/`) | `k8s` | Q1, Q5 `02744dc`; Q2 `c0f8f75`; Q3 `fadb0ce`; Q4 `11212b2` |
| NES-Single fresh-worker supplement (Q3/Q5 memory only) | `k8s_multiquery` | `a2e6cb5` |
| NES-Dist (three workers over TCP, no Kafka) | `k8s_distributed` (this branch) | `9fd26cf` |

**Results.** `benchmark_results/` is not in git. The thesis runs (`NES-Single`,
`NES-Single_fresh-worker_Q3-Q5`, `NES-Dist`, and `THESIS_RUNS.md`, which lists what each run is and the
caveats for citing it) are attached to the
[`thesis` release](https://github.com/isaac5475/NebulaStreamBenchmarking/releases/tag/thesis) as
`NebulaStreamBenchmarking_benchmark_results_thesis.tar.gz`, with `SHA256SUMS`. Unpack the archive in
the repository root; each run directory has its own `MANIFEST.sha256`.

**AI assistance.** `ai_logs/` holds the Claude Code session transcripts for this work; see
`ai_logs/README.md`. They are the same sessions as in luftdaten-flink: every session was started from
that repository and worked on both.

## Kubernetes deployment (NebulaStream)

As an alternative to the Docker Compose stack, NebulaStream components can be run
in a Kubernetes cluster (tested with Minikube). The manifests live under `k8s/`:

- `k8s/NebulaWorkerDeployment.yaml` — **three** NES workers (`nebula-worker-1/2/3`), each sized to 4096Mi memory / 4 CPU cores
- `k8s/NebulaWorkerService.yaml` — one **headless** Service per worker, so each name resolves to that worker's pod IP (see Notes)
- `k8s/NebulaCLIDeployment.yaml` — the long-running `nes-cli` container, used to submit queries via `kubectl exec`
- `k8s/NebulaDatagenConfig.yaml` — one ConfigMap holding three generator configs (`config-1/2/3.yaml`), identical apart from which dataset split each reads
- `k8s/NebulaDatagenJob.yaml` / `k8s/NebulaDatagenService.yaml` — three generator Jobs and their per-instance Services (`nebula-datagen-1/2/3`)
- `k8s/RtrackerNebulaDeployment.yaml` / `...Service.yaml` / `...Config.yaml` — the latency tracker that the query's sink writes to
- `utils/split_dataset.sh` — runs on the Minikube node; splits `data.csv` into the three interleaved parts the generators read

### Topology

Three generators each feed one worker over plain TCP. There is **no Kafka** and
no bridge; the engine reads TCP sources directly.

```
data_0.csv -> nebula-datagen-1 :9090 -> nebula-worker-1  SOURCE ------------\
data_1.csv -> nebula-datagen-2 :9090 -> nebula-worker-2  SOURCE -> SINK(1) --\
data_2.csv -> nebula-datagen-3 :9090 -> nebula-worker-3  SOURCE -> SINK(2) ---\
                                                                              v
                                       nebula-worker-1: UnionWith -> SELECTION
                                                     -> PROJECTION -> SINK(RESULTS)
                                                                          |
                                                                          v
                                                                 rtracker-nebula:9000
```

**Read this before interpreting results:** NES places the `SELECTION` and
`PROJECTION` *above* the union, on the sink worker. Workers 2 and 3 only read
their TCP source and forward raw tuples over the data plane — they do no
filtering. This is a fan-in topology, not a scale-out of the filter, and
worker-1 is the bottleneck. Confirm the placement for any new query with:

```bash
kubectl exec -i deploy/nebula-cli -- nes-cli -t - dump < queries/<file>.yaml
```

### Dataset split

Each generator serves a disjoint third of the dataset, interleaved by row:

| file | rows | instance | worker |
|---|---|---|---|
| `data_0.csv` | 0, 3, 6, … | `nebula-datagen-1` | `nebula-worker-1` |
| `data_1.csv` | 1, 4, 7, … | `nebula-datagen-2` | `nebula-worker-2` |
| `data_2.csv` | 2, 5, 8, … | `nebula-datagen-3` | `nebula-worker-3` |

Interleaving rather than cutting the file into three contiguous blocks is
deliberate: the dataset is time-ordered, so contiguous blocks would give each
worker a different two-year window and the three streams would have wildly
different event-time ranges.

At `data_rate: 5044168` per instance over two 300s periods, each instance emits
10,088,336 records against a ~10,088,338-row split — i.e. it stops just short of
wrapping its own file, and the three together cover the 30,265,013-row dataset
almost exactly once, each row emitted by exactly one instance. Wrapping would
send event time ~2 years backwards mid-run, so `run.sh` preflights this **per
instance** (an instance wrapping its own third would be invisible in an
aggregate check).

The split is produced by `utils/split_dataset.sh`, which `run.sh` copies to the
node and runs automatically unless `--skip-infra` is passed. It is idempotent
(skips the ~3.7 GB pass when the parts are present and newer than `data.csv`),
checks free space first, and writes via temp files so an interrupted run cannot
leave a partial part behind that the next run would trust.

The generator itself is *not* patched to do this. `infra/datagen_parallel` is a
submodule pinned to the same commit by `luftdaten-flink`, so a stride flag added
there would silently change the Flink side's generator too.

### Prerequisites

- A running Kubernetes cluster (e.g. `minikube start`)
- `kubectl` configured against that cluster
- `data.csv` present at `/home/docker/dataset/` on the node, with room for the
  split (~3.7 GB on top of the original)

### Deploy the Services before the Deployments

```bash
kubectl apply -f k8s/NebulaWorkerService.yaml
kubectl apply -f k8s/NebulaWorkerDeployment.yaml
kubectl apply -f k8s/NebulaCLIDeployment.yaml
```

### Wait for the pods to be ready

```bash
for i in 1 2 3; do kubectl rollout status deployment/nebula-worker-$i --timeout=120s; done
kubectl rollout status deployment/nebula-cli --timeout=60s
kubectl get pods -l 'app in (nebula-worker,nebula-cli)'
```

### Execute the query

```bash
kubectl exec deploy/nebula-cli -- nes-cli -t /catalog/Q1AQIHazardLevelStatelessFilterSPS30.yaml start
```

This prints a query id (e.g. `swift_friesian`). Check on it or stop it with:

```bash
kubectl exec deploy/nebula-cli -- nes-cli -t /catalog/<file>.yaml status <query-id>
kubectl exec deploy/nebula-cli -- nes-cli -t /catalog/<file>.yaml stop <query-id>
```

### Check worker logs

```bash
kubectl logs deploy/nebula-worker-1 -f     # sink worker: union, filter, sink
kubectl logs deploy/nebula-worker-2 -f     # source + network forward only
```

### Tear down

```bash
kubectl delete -f k8s/NebulaCLIDeployment.yaml
kubectl delete -f k8s/NebulaWorkerDeployment.yaml
kubectl delete -f k8s/NebulaWorkerService.yaml
```

### Notes

- **Query-file naming.** All query files must use the real in-cluster Service
  names (`nebula-worker-N:8080`, `nebula-datagen-N`, `rtracker-nebula`), not the
  compose aliases (`worker:8080`, `datagen-nebula`) — otherwise they fail with a
  DNS lookup error.
- **Only Q1 has been migrated to the 3-worker topology.** `Q2`–`Q5` (and
  `run_all_queries.sh`, which still iterates all five) still reference the
  single `nebula-worker`/`nebula-datagen` names and **will fail** until they are
  updated. For the windowed queries (Q3/Q4/Q5) that migration is not mechanical:
  the union happens before the window operators here, so they keep working under
  this fan-in shape, but any move to independent per-worker sinks would give
  each worker only its own 1/3 stride and produce partial windows.
- **Multi-worker topologies need explicit links.** A query spanning several
  workers must declare `downstream:` edges, or placement fails with
  `Query cannot be placed because the topology is not connected`. The accepted
  keys in a `workers:` entry are `host`, `data_address`, `max_operators`,
  `downstream`, `config`.
- **Why headless Services.** A worker needs a real `{Hostname}:{PORT}` for
  `--data_address`, and a ClusterIP is not a local interface, so a worker cannot
  bind its own ClusterIP Service name. With `clusterIP: None` the name resolves
  straight to the pod IP, which works as a bind target, a peer-dial target, and
  the `data_address` written in a topology file. Headless Services also do not
  proxy, so there is no port remapping: the data port is `:9090`, not the
  `:8090` the old single-worker Service exposed.
- **`--data_address` is required.** With a single worker there is no
  inter-worker exchange and nothing ever bound the data plane — a
  `/proc/net/tcp` on the old pod showed only 8080. It is set from the pod IP via
  the downward API rather than the Service name, which avoids the self-DNS
  startup race below and is valid whether NES treats the flag as a bind address,
  an advertised address, or both.
- Unlike Docker Compose, where `hostname: worker` lets the container resolve its
  own name, the Kubernetes worker binds gRPC with `--grpc=0.0.0.0:8080`; the
  Service is what makes it reachable under that name for *other* pods.
- **`--plot-pattern-out` is no longer free.** It used to read a TCP broadcast
  nothing else consumed while the engine read Kafka. Now the worker reads that
  same stream, so the capture adds a second client to the generator's
  `SharedClientHub` and every batch is sent twice. Leave it off for runs whose
  throughput numbers matter.
- If you re-create the cluster (e.g. `minikube delete`), reapply every manifest
  and re-run the dataset split — nothing here persists across cluster recreation.
- **This cluster is shared.** The worker/CLI/rtracker Deployments live in
  `default` under fixed names, so anyone else running this repo collides with
  you. Query submissions have been observed being stopped by another user's
  session ~60s after starting.
