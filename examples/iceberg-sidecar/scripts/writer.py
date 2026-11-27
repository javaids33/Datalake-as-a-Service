"""Upstream writer: Trino (standing in for Starburst) appends a batch to the
Iceberg table demo.trips. Every INSERT commits a new Iceberg snapshot.

    python scripts/writer.py --seed --rows 1000   # create table + first batch
    python scripts/writer.py --rows 500           # append another batch
"""

import argparse
import os
import time

import trino


def connect():
    host = os.environ.get("TRINO_HOST", "localhost")
    for attempt in range(60):
        try:
            conn = trino.dbapi.connect(host=host, port=8080, user="writer", catalog="iceberg", schema="demo")
            conn.cursor().execute("SELECT 1").fetchall()
            return conn
        except Exception as exc:  # Trino still starting
            if attempt == 59:
                raise
            print(f"waiting for trino ({exc.__class__.__name__})")
            time.sleep(2)


def run(cur, sql):
    cur.execute(sql)
    return cur.fetchall()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=500)
    ap.add_argument("--seed", action="store_true", help="create schema/table if missing")
    args = ap.parse_args()

    cur = connect().cursor()
    if args.seed:
        run(cur, "CREATE SCHEMA IF NOT EXISTS iceberg.demo")
        run(
            cur,
            """CREATE TABLE IF NOT EXISTS iceberg.demo.trips (
                 id BIGINT, batch INTEGER, city VARCHAR, fare_cents BIGINT, written_at TIMESTAMP(6)
               ) WITH (format = 'PARQUET')""",
        )
        if run(cur, "SELECT count(*) FROM iceberg.demo.trips")[0][0] > 0:
            print("seed: table already has data, skipping first batch")
            return

    start, batch = run(cur, "SELECT coalesce(max(id), 0), coalesce(max(batch), 0) FROM iceberg.demo.trips")[0]
    batch += 1
    run(
        cur,
        f"""INSERT INTO iceberg.demo.trips
            SELECT n, {batch},
                   element_at(ARRAY['NYC', 'SF', 'LA', 'CHI'], CAST(n % 4 AS INTEGER) + 1),
                   CAST(500 + (n * 37) % 5000 AS BIGINT),
                   localtimestamp(6)
            FROM UNNEST(sequence({start + 1}, {start + args.rows})) AS t(n)""",
    )
    snap = run(cur, 'SELECT snapshot_id FROM iceberg.demo."trips$snapshots" ORDER BY committed_at DESC LIMIT 1')[0][0]
    total = run(cur, "SELECT count(*) FROM iceberg.demo.trips")[0][0]
    print(f"trino: wrote batch {batch} ({args.rows} rows) -> iceberg snapshot {snap}; table now {total:,} rows")


if __name__ == "__main__":
    main()
