# Break or heal a service.
#   .\scripts\chaos.ps1 -Service payments -ErrorRate 0.4
#   .\scripts\chaos.ps1 -Service payments -LatencyMs 2000
#   .\scripts\chaos.ps1 -Service payments -Reset
param(
    [ValidateSet("gateway", "orders", "payments")][string]$Service = "payments",
    [double]$ErrorRate = -1,
    [int]$LatencyMs = 0,
    [switch]$Reset
)
$ports = @{ gateway = 8000; orders = 8001; payments = 8002 }
$url = "http://localhost:$($ports[$Service])/admin/chaos"
if (-not $Reset) {
    $query = @()
    if ($ErrorRate -ge 0) { $query += "error_rate=$ErrorRate" }
    if ($LatencyMs -gt 0) { $query += "extra_latency_ms=$LatencyMs" }
    if ($query.Count -gt 0) { $url += "?" + ($query -join "&") }
}
Invoke-RestMethod -Method Post -Uri $url
