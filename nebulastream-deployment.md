# Running a Continuous Query in NebulaStream

## Prerequisites

```bash
docker network create nes-network  # one-time only
docker compose up                  # starts worker + nes-cli containers

# Docker creates queries/, output/, state/ as root — fix ownership so you can write files
sudo chown -R $USER:$USER queries output state
```
---

## Step 1 — Write a topology file

Create `queries/my_query.yaml` with the following content. This example uses a built-in data generator so you can see output immediately without an external data source.

```yaml
query: |
  SELECT VALUE * UINT64(2) AS SCALED_VALUE
  FROM GENERATOR_SOURCE
  INTO RESULTS

sinks:
  - name: RESULTS
    host: worker:8080
    schema:
      - name: SCALED_VALUE
        type: UINT64
    type: File
    config:
      output_format: CSV
      file_path: /output/results.csv
      append: false
    parser_config:
      quote_strings: false

logical:
  - name: GENERATOR_SOURCE
    schema:
      - name: VALUE
        type: UINT64

physical:
  - logical: GENERATOR_SOURCE
    host: worker:8080
    parser_config:
      type: CSV
      fieldDelimiter: ","
    type: Generator
    source_config:
      generator_rate_type: FIXED
      generator_rate_config: emit_rate 25
      stop_generator_when_sequence_finishes: ALL
      seed: 5
      generator_schema: |
        SEQUENCE UINT64 0 250 1

workers:
  - host: worker:8080
    data_address: worker:9090
    max_operators: 10000
```

The generator emits integers 0–249 as a sequence (25/sec), doubles each value, and writes the result to `./output/results.csv` on the host. It stops automatically after exactly 250 rows.
**Fixed values** (come from `compose.yaml` — do not change):
| Key | Value |
|---|---|
| Worker gRPC address | `worker:8080` |
| Worker data address | `worker:9090` |
| Output directory | `/output/` (maps to `./output/` on host) |
| Topology directory | `/catalog/` (maps to `./queries/` on host) |
---

## Step 2 — Submit the query

```bash
docker exec nes-cli nes-cli -t /catalog/my_query.yaml start
# → { "query_id": "some_name" }
```

The `nes-cli` process exits. The query keeps running on the worker.
---

## Step 3 — Manage the running query

```bash
# Check status
docker exec nes-cli nes-cli -t /catalog/my_query.yaml status <query-id>

# Stop a specific query
docker exec nes-cli nes-cli -t /catalog/my_query.yaml stop <query-id>

# Stop all queries at once (restarts the worker, does not tear down the stack)
docker compose restart worker
```
---

## Source types

| Type | Runs until |
|---|---|
| `TCP` | Connection closes or query is stopped |
| `File` | End of file (then query stops itself) |
| `Generator` with `stop_generator_when_sequence_finishes: NONE` | Query is stopped explicitly |

Use `TCP` or `Generator` (with `NONE`) for a truly continuous query.

