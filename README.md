## Kubernetes deployment (NebulaStream)

As an alternative to the Docker Compose stack, NebulaStream components can be run
in a Kubernetes cluster (tested with Minikube). The manifests live under `k8s/`:

- `k8s/NebulaWorkerDeployment.yaml` — the NES worker (equivalent to the `worker` service in compose)
- `k8s/NebulaWorkerService.yaml` — exposes the worker so it's reachable by its DNS name (`worker`) from other pods
- `k8s/NebulaCLIDeployment.yaml` — the long-running `nes-cli` container (equivalent to the `nes-cli` service in compose), used to submit queries via `kubectl exec`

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

Same query-submission pattern as the Compose setup, but through `kubectl exec`
instead of `docker exec`:

```bash
kubectl exec -it deploy/nebula-cli -- nes-cli -d -t /catalog/DailyTemperatureBME280StreamJobDataGen.yaml register -x -i /catalog/DailyTemperatureBME280StreamJobDataGen.yaml
```

*(Adjust the exact `nes-cli` arguments to match your query file, as with the Compose flow.)*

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
  to bind on all interfaces; the `worker` Service is what makes it reachable
  under that DNS name for *other* pods, not for binding itself.
- If you re-create the cluster (e.g. `minikube delete`), remember to reapply
  all three manifests — nothing here persists across cluster recreation.