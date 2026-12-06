# Stops whatever is listening on the demo service ports (8000-8002).
Get-NetTCPConnection -LocalPort 8000, 8001, 8002 -State Listen -ErrorAction SilentlyContinue |
    ForEach-Object { Stop-Process -Id $_.OwningProcess -Force -ErrorAction SilentlyContinue }
Write-Host "Demo services stopped."
