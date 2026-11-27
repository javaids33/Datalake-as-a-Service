# Iceberg → DuckDB sidecar: one-way data flow demo

A runnable, local version of the simplest sidecar design:

1. The sidecar starts, reads the catalog, and copies the tenant's tables into in-memory DuckDB.
2. It polls the catalog for a new Iceberg snapshot ID. When one appears, it loads that snapshot in the background and swaps it in.
3. The app only reads from the sidecar.

Iceberg's snapshot ID is the version number, so the sidecar doesn't need its own versioning system.

**Does it work?** Yes. In the validation run, DuckDB returned exactly what Trino wrote: the same snapshot ID, row counts, per-batch counts and `SUM`. It picked up each new Trino write in about 0.5–1.6 s, and a reader sending queries during the swap got **0 errors in roughly 900–1,000 reads**. See [How validation works](#how-validation-works).

![Live dashboard](docs/dashboard.jpg)

## What runs

```
 upstream (outside the pod)                         the "pod"
┌───────────────────────────────────────┐        ┌───────────────────────────────────────────┐
│ Trino ──INSERT──▶ Parquet in MinIO    │        │ duck-sidecar   (DuckDB, in-memory)        │
│   └────commit──▶ Iceberg REST catalog │──read─▶│   poller: GET current-snapshot-id every 3s│
└───────────────────────────────────────┘  only  │   loader: iceberg_scan(metadata) → swap   │
                                                 │   API: /query /health /version /metrics / │
                                                 │ app ──▶ http://localhost:8080/query       │
                                                 └───────────────────────────────────────────┘
```

| Service | Image | Role |
|---|---|---|
| `minio` | minio/minio | S3 storage. Bucket `warehouse`, console at :9001 |
| `minio-init` | minio/mc | Creates the bucket and a **read-only** `sidecar` user |
| `iceberg-rest` | apache/iceberg-rest-fixture 1.9.2 | Iceberg REST catalog |
| `trino` | trinodb/trino 471 | Stands in for Starburst. Writes Iceberg tables. UI at :8081 |
| `seed` | duck-sidecar | One-shot job. Trino creates `iceberg.demo.trips` and writes the first 1,000 rows |
| `duck-sidecar` | duck-sidecar | The product: DuckDB plus the iceberg and httpfs extensions, a poller and an HTTP API. Dashboard at :8090 |
| `app` | duck-sidecar | Shares the sidecar's network namespace (`network_mode: service:duck-sidecar`), like two containers in one Kubernetes pod, so `localhost:8080` *is* the sidecar. Starts only after `/health` passes, like a readiness gate |
| `tools` | duck-sidecar | Toolbox for `writer.py` and `validate.py` (compose profile `tools`) |

## Run it

Requires Docker Desktop with about 4 GB of free memory, mostly for Trino.

```powershell
cd examples/iceberg-sidecar
.\demo.ps1          # Windows PowerShell
./demo.sh           # macOS / Linux / Git Bash
```

The script walks through the flow step by step:

1. `docker compose up --wait` starts the stack and opens the dashboard at http://localhost:8090.
2. **Upstream:** Trino shows the row count and the table's Iceberg snapshot history (`trips$snapshots`).
3. **Downstream:** the same query goes to the DuckDB sidecar, which reports which snapshot answered it.
4. Trino writes a new batch, which creates a new snapshot.
5. You watch the sidecar detect the new snapshot, load it and swap it in, with the timing.
6. The app container's log shows `<-- new snapshot`.
7. `validate.py` runs the full check.

Useful commands while it runs:

```bash
docker compose logs -f app duck-sidecar                            # watch reads and swaps live
docker compose run --rm tools python scripts/writer.py --rows 500  # new upstream snapshot
docker compose run --rm tools python scripts/validate.py           # re-run validation
curl localhost:8090/version                                        # snapshot IDs, data age, events
curl localhost:8090/metrics                                        # Prometheus text
curl -X POST localhost:8090/query -H 'Content-Type: application/json' \
     -d '{"sql":"SELECT city, count(*) FROM trips GROUP BY city"}'
.\demo.ps1 -Down   /   ./demo.sh down                              # remove everything
```

## How the sidecar works ([sidecar/sidecar.py](sidecar/sidecar.py))

**Startup.** The sidecar reads [config/team-alpha.yaml](config/team-alpha.yaml): the catalog URL, the list of tables and the refresh interval. S3 credentials come from env, standing in for a mounted secret or an IAM role. Here that is the MinIO user with the `readonly` policy, so the sidecar *cannot* write upstream. It loads every table, records each snapshot ID, and only then returns 200 on `/health`.

**Poll.** `GET /v1/namespaces/{ns}/tables/{table}` on the REST catalog returns `current-snapshot-id` and `metadata-location`. That is one small HTTP call, with no data read.

**Load + swap.** When the snapshot ID changes:

```sql
CREATE TABLE trips__snap_<id> AS SELECT * FROM iceberg_scan('<metadata-location>');  -- no lock, readers unaffected
BEGIN; CREATE OR REPLACE VIEW trips AS SELECT * FROM trips__snap_<id>; COMMIT;     -- atomic swap
DROP TABLE trips__snap_<old>;                                                      -- in-flight reads keep their MVCC snapshot
```

The scan is pinned to the exact metadata file the poller saw, not to "latest". That guarantees the rows in memory belong to the snapshot ID the sidecar reports, so there is no race between the poll and the load.

**Serve.** The app queries a view called `trips`. Every `/query` response includes `snapshots: {"trips": <id>}`, so callers know exactly which version answered. Only read-only SQL is accepted; anything else returns 400.

**Memory.** A refresh briefly holds two copies, so the container limit is set to about 2–3× the dataset (`deploy.resources.limits.memory: 1g` here).

**Metrics.** `/metrics` and `/version` expose the snapshot ID, data age, load time, row count, query count, query errors and average query latency.

## How validation works

[scripts/validate.py](scripts/validate.py) treats **Trino as the source of truth**. It asks Trino and the sidecar the same questions and requires identical answers.

| # | Check | How |
|---|---|---|
| 1 | Sidecar is ready | `/health` returns 200 |
| 2 | Same version | Latest `snapshot_id` from Trino's `"trips$snapshots"` == `snapshots.trips` in the sidecar's response |
| 3 | Same data | `count(*)`, `sum(fare_cents)`, `count(DISTINCT batch)`, `max(id)` and per-batch row counts are equal |
| 4 | New write is picked up | Trino inserts 750 rows. The script polls `/version` until the sidecar serves the new snapshot ID, then reports the lag |
| 5 | Reads never break during refresh | A background thread sends queries to `/query` throughout the write → detect → load → swap and must see **0 errors** |
| 6 | Still consistent | Checks 2–3 again after the swap |
| 7 | Read-only | `DELETE FROM trips` is rejected with 400 |

Output from a real run:

```
  PASS  sidecar /health is 200 (ready)
  PASS  before write: snapshot ID matches  trino=4612625558444039889 sidecar=4612625558444039889
  PASS  before write: count/sum/batches/max(id) match  trino=[1500, 4472750, 2, 1500] sidecar=[1500, 4472750, 2, 1500]
  PASS  before write: per-batch row counts match  2 batches
  trino: wrote batch 3 (750 rows) -> iceberg snapshot 7419026916845550009; table now 2,250 rows
  PASS  trino committed a new snapshot  4612625558444039889 -> 7419026916845550009
  PASS  sidecar picked up the new snapshot  in 1.5s (poll + load + swap)
  PASS  zero read errors during refresh  885 reads, 0 errors []
  PASS  after write: snapshot ID matches  trino=7419026916845550009 sidecar=7419026916845550009
  PASS  after write: count/sum/batches/max(id) match  trino=[2250, 6677875, 3, 2250] sidecar=[2250, 6677875, 3, 2250]
  PASS  after write: per-batch row counts match  3 batches
  PASS  sidecar rejects writes  sidecar is read-only: SELECT/WITH/DESCRIBE/SHOW/SUMMARIZE/EXPLAIN only
ALL 11 CHECKS PASSED
```

The script exits non-zero if any check fails, so it can be used as-is in CI.

## Scope and what's left out

- **Transport:** HTTP + JSON, the simplest option. Arrow Flight would be faster for large results. The other option, where the sidecar keeps a `.duckdb` file on a shared volume and the app opens it read-only, is not implemented here.
- **Published snapshots:** skipped on purpose. Every pod reads Iceberg directly, and the slow first read happens once per pod. Add a snapshot layer only if cold starts or per-pod catalog credentials become a problem.
- **Catalog persistence:** the REST fixture keeps its catalog in memory, so `docker compose down` starts fresh. That's fine for a demo; production uses Starburst's or Polaris/Glue's catalog.
- **Tenant scoping:** `filter:` in the config applies a row filter at load time. Each tenant's config lists only its own tables.
- This example is self-contained and doesn't depend on the larger `src/dlsidecar` package. It is the minimal one-way core that package's read path can be built on.
