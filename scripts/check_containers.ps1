$ErrorActionPreference = "Stop"

Write-Host "› Checking FastAPI health..."
$health = Invoke-RestMethod -Uri "http://127.0.0.1:8000/health" -Method GET
$health | ConvertTo-Json
if (-not $health.ok) { throw "FastAPI health not OK" }
Write-Host "OK - FastAPI health OK`n"

Write-Host "› Postgres: SELECT * FROM orders LIMIT 5;"
docker compose exec -T postgres psql -U postgres -d shop -c 'SELECT * FROM orders LIMIT 5;'
Write-Host "OK - Orders query OK`n"

Write-Host "› Postgres: SELECT now();"
docker compose exec -T postgres psql -U postgres -d shop -c 'SELECT now();'
Write-Host "OK - now() query OK`n"

Write-Host "› ETL: python /app/etl.py"
$etlOut = docker compose exec -T app python /app/etl.py
$etlOut | Out-Host
if (-not ($etlOut -match "ETL done.")) { throw "ETL output did not end with 'ETL done.'" }
Write-Host "OK - ETL output OK (ETL done.)"
