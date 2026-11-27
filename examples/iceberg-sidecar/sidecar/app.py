"""The application container. It knows nothing about Iceberg, S3 or Trino —
it only queries the sidecar on localhost, like a container in the same pod."""

import os
import time

import httpx

URL = os.environ.get("SIDECAR_URL", "http://localhost:8080")
SQL = "SELECT count(*) AS trips, max(batch) AS latest_batch, sum(fare_cents) / 100.0 AS revenue FROM trips"

client = httpx.Client(base_url=URL, timeout=5)
last_snapshot = None
while True:
    try:
        r = client.post("/query", json={"sql": SQL})
        r.raise_for_status()
        body = r.json()
        trips, batch, revenue = body["rows"][0]
        snap = body["snapshots"]["trips"]
        marker = "  <-- new snapshot" if last_snapshot and snap != last_snapshot else ""
        print(
            f"[app] trips={trips:>6,}  latest_batch={batch:>3}  revenue=${revenue:>12,.2f}  "
            f"snapshot={snap}  {body['elapsed_ms']:>5.1f} ms{marker}",
            flush=True,
        )
        last_snapshot = snap
    except Exception as exc:
        print(f"[app] ERROR {exc}", flush=True)
    time.sleep(2)
