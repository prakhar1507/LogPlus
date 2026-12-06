# Starts the three demo services WITHOUT Docker (lighter on an 8 GB machine).
# Run from the project root:  .\scripts\run_local.ps1
$root = Split-Path -Parent $PSScriptRoot
$services = Join-Path $root "services"
$logs = Join-Path $root "logs"
New-Item -ItemType Directory -Force -Path $logs | Out-Null

function Start-Service-Proc($name, $port, $downstream) {
    $env:SERVICE_NAME = $name
    $env:DOWNSTREAM_URL = $downstream
    $env:LOG_PATH = Join-Path $logs "$name.log"
    Start-Process -FilePath "python" `
        -ArgumentList "-m", "uvicorn", "app:app", "--port", $port `
        -WorkingDirectory $services -WindowStyle Minimized
    Write-Host "Started $name on port $port"
}

Start-Service-Proc "payments" 8002 ""
Start-Service-Proc "orders"   8001 "http://localhost:8002"
Start-Service-Proc "gateway"  8000 "http://localhost:8001"
Write-Host "Done. Logs are written to $logs"
