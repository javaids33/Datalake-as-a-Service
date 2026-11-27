# Walks through the downward flow: Trino -> Iceberg on MinIO -> DuckDB sidecar -> app.
# Usage:  .\demo.ps1            (run from examples/iceberg-sidecar)
#         .\demo.ps1 -Down      (tear everything down)
param([switch]$Down)
$ErrorActionPreference = "Continue"   # docker writes progress to stderr
$PSNativeCommandArgumentPassing = "Legacy"   # PS 7.3+: pass \" to docker like 5.1 does
Set-Location $PSScriptRoot

if ($Down) { docker compose down -v; exit }

function Step($n, $text) { Write-Host ""; Write-Host "== $n. $text " -ForegroundColor Cyan }
function Trino($sql)     { docker compose exec -T trino trino --catalog iceberg --schema demo --output-format ALIGNED --execute $sql 2>&1 |
                           ForEach-Object { "$_" } | Where-Object { $_ -notmatch 'jline|dumb terminal' } }
function Sidecar($sql)   {
    $r = Invoke-RestMethod -Method Post -Uri http://localhost:8090/query -ContentType "application/json" -Body (@{ sql = $sql } | ConvertTo-Json)
    $r.rows | ForEach-Object { "  " + ($_ -join " | ") }
    Write-Host ("  (answered by DuckDB from snapshot {0} in {1} ms)" -f $r.snapshots.trips, $r.elapsed_ms) -ForegroundColor DarkGray
}
function Version { (Invoke-RestMethod http://localhost:8090/version).tables.trips }

Step 1 "Start MinIO, Iceberg REST catalog, Trino, seed data, sidecar and app"
docker compose up -d --build --wait duck-sidecar app
if ($LASTEXITCODE -ne 0) { Write-Host "compose up failed" -ForegroundColor Red; exit 1 }
Write-Host "  dashboard : http://localhost:8090      (live flow diagram)" -ForegroundColor Yellow
Write-Host "  trino UI  : http://localhost:8081      (user: anything)"
Write-Host "  minio     : http://localhost:9001      (admin / password) -> bucket 'warehouse'"
Start-Process "http://localhost:8090"

Step 2 "Upstream: what Trino has in iceberg.demo.trips"
Trino 'SELECT count(*) AS trips, max(batch) AS batches, sum(fare_cents) AS fare_cents FROM trips'
Trino 'SELECT snapshot_id, operation, committed_at FROM \"trips$snapshots\" ORDER BY committed_at'

Step 3 "Downstream: same question asked to the DuckDB sidecar"
Sidecar "SELECT count(*) AS trips, max(batch) AS batches, sum(fare_cents) AS fare_cents FROM trips"

Step 4 "Trino writes a new batch (new Iceberg snapshot)"
$before = (Version).snapshot_id
docker compose run --rm tools python scripts/writer.py --rows 500

Step 5 "Watch the sidecar detect it, load it and swap it in"
$sw = [Diagnostics.Stopwatch]::StartNew()
do { Start-Sleep -Milliseconds 300; $v = Version } while ($v.snapshot_id -eq $before -and $sw.Elapsed.TotalSeconds -lt 60)
Write-Host ("  snapshot {0} -> {1} after {2:N1}s ({3} rows, load {4} ms)" -f $before, $v.snapshot_id, $sw.Elapsed.TotalSeconds, $v.rows, $v.load_ms) -ForegroundColor Green
Sidecar "SELECT batch, count(*) AS rows FROM trips GROUP BY batch ORDER BY batch"

Step 6 "The app container (queries localhost:8080 only) noticed too"
Start-Sleep -Seconds 3   # app polls every 2s
docker compose logs --tail 6 app

Step 7 "Validation: Trino vs DuckDB, plus a write during live reads"
docker compose run --rm tools python scripts/validate.py
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host ""
Write-Host "Keep watching:  docker compose logs -f app duck-sidecar" -ForegroundColor Yellow
Write-Host "Write more:     docker compose run --rm tools python scripts/writer.py --rows 500"
Write-Host "Tear down:      .\demo.ps1 -Down"
