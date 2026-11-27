#!/usr/bin/env bash
# Walks through the downward flow: Trino -> Iceberg on MinIO -> DuckDB sidecar -> app.
# Usage:  ./demo.sh          (run from examples/iceberg-sidecar)
#         ./demo.sh down     (tear everything down)
set -euo pipefail
cd "$(dirname "$0")"
[[ "${1:-}" == "down" ]] && { docker compose down -v; exit; }

step()    { printf '\n\033[36m== %s. %s\033[0m\n' "$1" "$2"; }
trino()   { docker compose exec -T trino trino --catalog iceberg --schema demo --output-format ALIGNED --execute "$1" 2> >(grep -vE 'jline|dumb terminal' >&2); }
sidecar() { curl -s -X POST localhost:8090/query -H 'Content-Type: application/json' -d "{\"sql\": \"$1\"}"; echo; }
snap()    { curl -s localhost:8090/version | grep -o '"snapshot_id":[0-9]*' | head -1 | cut -d: -f2; }

step 1 "Start MinIO, Iceberg REST catalog, Trino, seed data, sidecar and app"
docker compose up -d --build --wait duck-sidecar app
echo "  dashboard : http://localhost:8090   trino UI : http://localhost:8081   minio : http://localhost:9001 (admin/password)"

step 2 "Upstream: what Trino has in iceberg.demo.trips"
trino 'SELECT count(*) AS trips, max(batch) AS batches, sum(fare_cents) AS fare_cents FROM trips'
trino 'SELECT snapshot_id, operation, committed_at FROM "trips$snapshots" ORDER BY committed_at'

step 3 "Downstream: same question asked to the DuckDB sidecar"
sidecar "SELECT count(*) AS trips, max(batch) AS batches, sum(fare_cents) AS fare_cents FROM trips"

step 4 "Trino writes a new batch (new Iceberg snapshot)"
before=$(snap)
docker compose run --rm tools python scripts/writer.py --rows 500

step 5 "Watch the sidecar detect it, load it and swap it in"
for _ in $(seq 1 200); do [[ "$(snap)" != "$before" ]] && break; sleep 0.3; done
echo "  snapshot $before -> $(snap)"
sidecar "SELECT batch, count(*) AS rows FROM trips GROUP BY batch ORDER BY batch"

step 6 "The app container (queries localhost:8080 only) noticed too"
sleep 3   # app polls every 2s
docker compose logs --tail 6 app

step 7 "Validation: Trino vs DuckDB, plus a write during live reads"
docker compose run --rm tools python scripts/validate.py

echo; echo "Keep watching: docker compose logs -f app duck-sidecar"
