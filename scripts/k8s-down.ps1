$ErrorActionPreference = "Stop"
$CLUSTER = "brewery"

if (-not (Get-Command k3d -ErrorAction SilentlyContinue)) { throw "k3d not found in PATH" }

k3d cluster delete $CLUSTER
Write-Host "✅ Deleted k3d cluster '$CLUSTER'"