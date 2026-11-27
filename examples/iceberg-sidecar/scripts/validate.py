"""End-to-end validation: can DuckDB (in the sidecar) serve what Trino wrote?

Trino is the source of truth. For each check we ask Trino and the sidecar the
same question and require identical answers:

  1. sidecar is ready (/health 200)
  2. sidecar serves the SAME Iceberg snapshot ID Trino just committed
  3. row count, per-batch counts and SUM(fare_cents) match exactly
  4. Trino writes a new batch -> sidecar detects the new snapshot and swaps it in
  5. while that refresh happens, a reader hammering /query sees zero errors
  6. after the swap, all answers match Trino again
  7. the sidecar rejects writes (read-only)

Exit code 0 = all passed.
"""

import os
import subprocess
import sys
import threading
import time

import httpx
import trino

SIDECAR = os.environ.get("SIDECAR_URL", "http://localhost:8090")
TRINO_HOST = os.environ.get("TRINO_HOST", "localhost")
GREEN, RED, DIM, END = "\033[32m", "\033[31m", "\033[2m", "\033[0m"

sidecar = httpx.Client(base_url=SIDECAR, timeout=10)
tcur = trino.dbapi.connect(host=TRINO_HOST, port=8080, user="validator", catalog="iceberg", schema="demo").cursor()
results: list[tuple[str, bool, str]] = []

AGG_SQL = "SELECT count(*), sum(fare_cents), count(DISTINCT batch), max(id) FROM trips"
BATCH_SQL = "SELECT batch, count(*) FROM trips GROUP BY batch ORDER BY batch"


def check(name: str, ok: bool, detail: str = "") -> bool:
    results.append((name, ok, detail))
    print(f"  {GREEN + 'PASS' if ok else RED + 'FAIL'}{END}  {name}  {DIM}{detail}{END}")
    return ok


def trino_rows(sql: str):
    tcur.execute(sql)
    return [list(r) for r in tcur.fetchall()]


def trino_snapshot() -> int:
    return trino_rows('SELECT snapshot_id FROM "trips$snapshots" ORDER BY committed_at DESC LIMIT 1')[0][0]


def duck(sql: str):
    r = sidecar.post("/query", json={"sql": sql})
    r.raise_for_status()
    return r.json()


def compare(label: str) -> None:
    t_snap = trino_snapshot()
    d = duck(AGG_SQL)
    check(f"{label}: snapshot ID matches", d["snapshots"]["trips"] == t_snap,
          f"trino={t_snap} sidecar={d['snapshots']['trips']}")
    t_agg = trino_rows(AGG_SQL)[0]
    check(f"{label}: count/sum/batches/max(id) match", d["rows"][0] == t_agg,
          f"trino={t_agg} sidecar={d['rows'][0]}")
    t_b, d_b = trino_rows(BATCH_SQL), duck(BATCH_SQL)["rows"]
    check(f"{label}: per-batch row counts match", t_b == d_b, f"{len(t_b)} batches")


def main() -> int:
    print(f"\nValidating sidecar {SIDECAR} against trino {TRINO_HOST}:8080\n")

    # 1. ready
    for _ in range(60):
        try:
            if sidecar.get("/health").status_code == 200:
                break
        except httpx.HTTPError:
            pass
        time.sleep(1)
    if not check("sidecar /health is 200 (ready)", sidecar.get("/health").status_code == 200):
        return 1

    # 2-3. same data as Trino right now
    compare("before write")

    # 4-5. write a new batch upstream while a reader hammers the sidecar
    before = duck("SELECT 1")["snapshots"]["trips"]
    stop, reads, errors = threading.Event(), [0], []

    def reader():
        c = httpx.Client(base_url=SIDECAR, timeout=10)
        while not stop.is_set():
            try:
                c.post("/query", json={"sql": AGG_SQL}).raise_for_status()
                reads[0] += 1
            except Exception as exc:
                errors.append(repr(exc))

    th = threading.Thread(target=reader, daemon=True)
    th.start()
    out = subprocess.run([sys.executable, os.path.join(os.path.dirname(__file__), "writer.py"), "--rows", "750"],
                         capture_output=True, text=True, env={**os.environ, "TRINO_HOST": TRINO_HOST})
    print(f"  {DIM}{out.stdout.strip() or out.stderr.strip()}{END}")
    new_snap = trino_snapshot()
    check("trino committed a new snapshot", out.returncode == 0 and new_snap != before,
          f"{before} -> {new_snap}")

    started, served = time.time(), before
    while time.time() - started < 60 and served != new_snap:
        time.sleep(0.25)
        served = sidecar.get("/version").json()["tables"]["trips"]["snapshot_id"]
    lag = time.time() - started
    time.sleep(1)  # keep reading across the swap
    stop.set()
    th.join()
    check("sidecar picked up the new snapshot", served == new_snap, f"in {lag:.1f}s (poll + load + swap)")
    check("zero read errors during refresh", not errors, f"{reads[0]} reads, {len(errors)} errors {errors[:2]}")

    # 6. consistent again
    compare("after write")

    # 7. read-only
    r = sidecar.post("/query", json={"sql": "DELETE FROM trips"})
    check("sidecar rejects writes", r.status_code == 400, r.json().get("detail", ""))

    failed = [n for n, ok, _ in results if not ok]
    print(f"\n{GREEN + 'ALL ' + str(len(results)) + ' CHECKS PASSED' if not failed else RED + f'{len(failed)} FAILED'}{END}\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
