# Publish the WikiPulse web UIs on this machine's Tailscale name (private to your tailnet).
# Needs Tailscale installed and logged in (docs/remote-access.md). Run in PowerShell:
#
#   powershell -ExecutionPolicy Bypass -File scripts\remote_serve.ps1           # Compose + kind UIs
#   powershell -ExecutionPolicy Bypass -File scripts\remote_serve.ps1 -Off      # stop serving
#
# Each UI gets its own HTTPS port on https://<machine>.<tailnet>.ts.net:<port>. Nothing is opened
# on the LAN or the Internet: only devices logged into the same tailnet can connect.
param([switch]$Off)

$ErrorActionPreference = "Stop"
$ts = (Get-Command tailscale -ErrorAction SilentlyContinue).Source
if (-not $ts) { $ts = "C:\Program Files\Tailscale\tailscale.exe" }
if (-not (Test-Path $ts)) { throw "tailscale.exe not found: install Tailscale first (docs/remote-access.md)" }

if ($Off) {
    & $ts serve reset
    Write-Host "Tailscale Serve reset: nothing is served any more."
    exit 0
}

# external HTTPS port -> local service (Docker Compose, then the kind cluster)
$routes = [ordered]@{
    443   = @("http://127.0.0.1:3000",  "Grafana (Compose)")
    8420  = @("http://127.0.0.1:4200",  "Prefect UI (Compose)")
    8500  = @("http://127.0.0.1:5000",  "MLflow (Compose)")
    8090  = @("http://127.0.0.1:9090",  "Prometheus (Compose)")
    8093  = @("http://127.0.0.1:9093",  "Alertmanager (Compose)")
    8800  = @("http://127.0.0.1:18000", "model-server /docs (Compose)")
    10300 = @("http://127.0.0.1:30300", "Grafana (kind)")
    10420 = @("http://127.0.0.1:30420", "Prefect UI (kind)")
    10500 = @("http://127.0.0.1:30500", "MLflow (kind)")
    10090 = @("http://127.0.0.1:30090", "Prometheus (kind)")
    10080 = @("http://127.0.0.1:30080", "Argo CD (kind)")
}
foreach ($port in $routes.Keys) {
    & $ts serve --bg --yes "--https=$port" $routes[$port][0] | Out-Null
}

$dns = ((& $ts status --json | ConvertFrom-Json).Self.DNSName).TrimEnd(".")
Write-Host ""
Write-Host "Open from any device logged into the same tailnet:"
foreach ($port in $routes.Keys) {
    $url = if ($port -eq 443) { "https://$dns/" } else { "https://${dns}:$port/" }
    Write-Host ("  {0,-30} {1}" -f $routes[$port][1], $url)
}
Write-Host ""
Write-Host "Check: tailscale serve status    Stop: scripts\remote_serve.ps1 -Off"
