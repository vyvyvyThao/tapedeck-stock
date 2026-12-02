# Starts the whole Tapedeck system on this machine:
#   1. Kafka, Postgres and the Kafka UI (Docker Compose)
#   2. builds the solution once
#   3. opens one PowerShell window per service, so each one's status line is visible
#
# Usage, from the repo root:   .\scripts\start-all.ps1
# Stop: Ctrl+C in each service window; then  docker compose down  (data is kept).

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

Write-Host 'Starting Kafka, Postgres and Kafka UI...'
docker compose up -d
if ($LASTEXITCODE -ne 0) { throw 'docker compose failed. Is Docker Desktop running?' }

Write-Host 'Building...'
dotnet build Tapedeck.slnx --nologo -v quiet
if ($LASTEXITCODE -ne 0) { throw 'Build failed.' }

# Order matters only a little: producers first, then the services that read their topics.
$services = 'Ingestor', 'Candles', 'Books', 'Alerts', 'Dashboard'
foreach ($service in $services) {
    $project = "src/Tapedeck.$service"
    Start-Process powershell -WorkingDirectory $root -ArgumentList @(
        '-NoExit', '-Command',
        "`$host.UI.RawUI.WindowTitle = 'Tapedeck $service'; dotnet run --no-build --project $project"
    )
}

Write-Host ''
Write-Host 'Started. Dashboard: http://localhost:5080   Kafka UI: http://localhost:8080'
