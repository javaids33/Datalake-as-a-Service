"""duck-sidecar: a read-only, in-memory DuckDB copy of a tenant's Iceberg tables.

Startup : read config -> load every table into memory -> /health turns 200.
Refresh : poll the REST catalog for each table's current snapshot ID; when it
          changes, load that exact snapshot into a NEW in-memory table, swap the
          app-facing view to it in one transaction, then drop the old copy.
Serving : POST /query (read-only SQL), GET /health, /version, /metrics, / (dashboard).

The sidecar never writes upstream and never talks to Trino/Starburst. Iceberg's
snapshot ID is the version number; there is no second versioning system.
"""

from __future__ import annotations

import logging
import os
import re
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path

import duckdb
import httpx
import yaml
from fastapi import FastAPI, HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import HTMLResponse, PlainTextResponse
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO, format="%(asctime)s [sidecar] %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("sidecar")
logging.getLogger("httpx").setLevel(logging.WARNING)

CONFIG = yaml.safe_load(Path(os.environ.get("SIDECAR_CONFIG", "/config/team-alpha.yaml")).read_text())
REFRESH_SECONDS = float(CONFIG.get("refresh_interval_seconds", 5))
READ_ONLY_SQL = re.compile(r"^\s*(select|with|describe|show|summarize|explain|from|pragma\s+table_info)\b", re.I)


@dataclass
class TableState:
    namespace: str
    table: str
    alias: str
    row_filter: str | None = None
    snapshot_id: int | None = None          # snapshot currently served to the app
    upstream_snapshot_id: int | None = None  # latest snapshot the poller has seen
    physical: str | None = None              # in-memory table backing the view
    rows: int = 0
    loaded_at: float | None = None
    load_ms: float | None = None
    loads: int = 0


@dataclass
class State:
    tables: dict[str, TableState] = field(default_factory=dict)
    ready: bool = False
    started_at: float = field(default_factory=time.time)
    events: deque = field(default_factory=lambda: deque(maxlen=50))
    queries: int = 0
    query_errors: int = 0
    query_ms_total: float = 0.0
    last_query_ms: float | None = None
    poll_errors: int = 0


state = State()
db = duckdb.connect(":memory:")
http = httpx.Client(base_url=CONFIG["catalog"]["uri"].rstrip("/"), timeout=10)
_refresh_lock = threading.Lock()   # one loader at a time; readers never take it


def event(kind: str, msg: str, **extra) -> None:
    log.info("%-8s %s", kind, msg)
    state.events.appendleft({"ts": time.time(), "kind": kind, "msg": msg, **extra})


def setup_duckdb() -> None:
    s3 = CONFIG["s3"]
    db.execute("LOAD httpfs; LOAD avro; LOAD iceberg;")
    db.execute(
        """CREATE OR REPLACE SECRET lake (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, REGION ?,
           URL_STYLE ?, USE_SSL ?)""",
        [
            os.environ["AWS_ACCESS_KEY_ID"],
            os.environ["AWS_SECRET_ACCESS_KEY"],
            s3["endpoint"],
            s3.get("region", "us-east-1"),
            s3.get("url_style", "vhost"),
            bool(s3.get("use_ssl", True)),
        ],
    )


def current_snapshot(t: TableState) -> tuple[int | None, str]:
    """Ask the Iceberg REST catalog which snapshot is current. Cheap: one small HTTP GET."""
    r = http.get(f"/v1/namespaces/{t.namespace}/tables/{t.table}")
    r.raise_for_status()
    body = r.json()
    snap = body["metadata"].get("current-snapshot-id")
    return (None if snap in (None, -1) else int(snap)), body["metadata-location"]


def load(t: TableState, snapshot_id: int, metadata_location: str) -> None:
    """Copy one exact snapshot into memory, then atomically repoint the view at it."""
    started = time.perf_counter()
    physical = f"{t.alias}__snap_{snapshot_id:x}"
    where = f" WHERE {t.row_filter}" if t.row_filter else ""
    meta = metadata_location.replace("'", "''")
    cur = db.cursor()
    # Pinning to the metadata file (not "latest") guarantees the data we load
    # is exactly the snapshot ID we record — no race between poll and load.
    cur.execute(f'CREATE OR REPLACE TABLE "{physical}" AS SELECT * FROM iceberg_scan(\'{meta}\'){where}')
    rows = cur.execute(f'SELECT count(*) FROM "{physical}"').fetchone()[0]

    old = t.physical
    cur.execute("BEGIN TRANSACTION")
    cur.execute(f'CREATE OR REPLACE VIEW "{t.alias}" AS SELECT * FROM "{physical}"')
    cur.execute("COMMIT")
    if old and old != physical:
        cur.execute(f'DROP TABLE IF EXISTS "{old}"')   # in-flight readers keep their MVCC snapshot

    previous = t.snapshot_id
    t.physical, t.snapshot_id, t.rows = physical, snapshot_id, rows
    t.loaded_at, t.load_ms, t.loads = time.time(), (time.perf_counter() - started) * 1000, t.loads + 1
    event(
        "SWAP" if previous else "LOAD",
        f"{t.alias}: snapshot {previous or '-'} -> {snapshot_id} ({rows:,} rows in {t.load_ms:.0f} ms)",
        table=t.alias, snapshot_id=snapshot_id, previous=previous, rows=rows, load_ms=round(t.load_ms, 1),
    )


def refresh_all() -> None:
    with _refresh_lock:
        for t in state.tables.values():
            try:
                snap, meta = current_snapshot(t)
            except Exception as exc:  # catalog blip: keep serving the copy we have
                state.poll_errors += 1
                event("ERROR", f"poll {t.alias}: {exc}")
                continue
            t.upstream_snapshot_id = snap
            if snap is not None and snap != t.snapshot_id:
                if t.snapshot_id is not None:
                    event("DETECT", f"{t.alias}: new upstream snapshot {snap}", table=t.alias, snapshot_id=snap)
                try:
                    load(t, snap, meta)
                except Exception as exc:
                    event("ERROR", f"load {t.alias}@{snap}: {exc}")
        state.ready = all(t.snapshot_id is not None for t in state.tables.values())


def poller(stop: threading.Event) -> None:
    while not stop.wait(REFRESH_SECONDS if state.ready else 1.0):
        refresh_all()


@asynccontextmanager
async def lifespan(_: FastAPI):
    for spec in CONFIG["tables"]:
        alias = spec.get("as", spec["table"])
        state.tables[alias] = TableState(spec["namespace"], spec["table"], alias, spec.get("filter"))
    setup_duckdb()
    event("START", f"tenant={CONFIG.get('tenant')} catalog={CONFIG['catalog']['uri']} tables={list(state.tables)}")
    refresh_all()   # initial load runs before we accept traffic
    stop = threading.Event()
    threading.Thread(target=poller, args=(stop,), daemon=True).start()
    yield
    stop.set()


app = FastAPI(title="duck-sidecar", lifespan=lifespan)


class QueryRequest(BaseModel):
    sql: str


@app.post("/query")
def query(req: QueryRequest):
    if not READ_ONLY_SQL.match(req.sql):
        raise HTTPException(400, "sidecar is read-only: SELECT/WITH/DESCRIBE/SHOW/SUMMARIZE/EXPLAIN only")
    if not state.ready:
        raise HTTPException(503, "sidecar still loading")
    versions = {a: t.snapshot_id for a, t in state.tables.items()}
    started = time.perf_counter()
    try:
        cur = db.cursor()
        cur.execute(req.sql)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
    except duckdb.Error as exc:
        state.query_errors += 1
        raise HTTPException(400, str(exc)) from exc
    elapsed = (time.perf_counter() - started) * 1000
    state.queries += 1
    state.query_ms_total += elapsed
    state.last_query_ms = elapsed
    return jsonable_encoder(
        {"columns": cols, "rows": rows, "row_count": len(rows), "elapsed_ms": round(elapsed, 2), "snapshots": versions}
    )


@app.get("/health")
def health():
    body = {"ready": state.ready, "tables": {a: t.snapshot_id for a, t in state.tables.items()}}
    if not state.ready:
        raise HTTPException(503, body)
    return body


@app.get("/version")
def version():
    now = time.time()
    return {
        "tenant": CONFIG.get("tenant"),
        "ready": state.ready,
        "refresh_interval_seconds": REFRESH_SECONDS,
        "tables": {
            a: {
                "source": f"{t.namespace}.{t.table}",
                "snapshot_id": t.snapshot_id,
                "upstream_snapshot_id": t.upstream_snapshot_id,
                "in_sync": t.snapshot_id == t.upstream_snapshot_id,
                "rows": t.rows,
                "loads": t.loads,
                "load_ms": t.load_ms and round(t.load_ms, 1),
                "data_age_seconds": t.loaded_at and round(now - t.loaded_at, 1),
            }
            for a, t in state.tables.items()
        },
        "queries": state.queries,
        "query_errors": state.query_errors,
        "avg_query_ms": round(state.query_ms_total / state.queries, 2) if state.queries else None,
        "events": list(state.events)[:20],
    }


@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    now, out = time.time(), []
    for a, t in state.tables.items():
        lbl = f'table="{a}"'
        out += [
            f"sidecar_snapshot_id{{{lbl}}} {t.snapshot_id or 0}",
            f"sidecar_data_age_seconds{{{lbl}}} {now - t.loaded_at if t.loaded_at else -1:.1f}",
            f"sidecar_load_ms{{{lbl}}} {t.load_ms or 0:.1f}",
            f"sidecar_rows{{{lbl}}} {t.rows}",
            f"sidecar_loads_total{{{lbl}}} {t.loads}",
        ]
    out += [
        f"sidecar_queries_total {state.queries}",
        f"sidecar_query_errors_total {state.query_errors}",
        f"sidecar_query_ms_avg {state.query_ms_total / state.queries if state.queries else 0:.2f}",
        f"sidecar_poll_errors_total {state.poll_errors}",
        f"sidecar_ready {int(state.ready)}",
    ]
    return "\n".join(out) + "\n"


@app.get("/", response_class=HTMLResponse)
def dashboard():
    return Path(__file__).with_name("dashboard.html").read_text(encoding="utf-8")
