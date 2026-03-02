$ErrorActionPreference = "Stop"

$CLUSTER   = "brewery"
$NAMESPACE = "brewery"

Write-Host "==> Checking prerequisites..."
if (-not (Get-Command k3d -ErrorAction SilentlyContinue)) { throw "k3d not found in PATH" }
if (-not (Get-Command kubectl -ErrorAction SilentlyContinue)) { throw "kubectl not found in PATH" }
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { throw "docker not found in PATH" }

Write-Host "==> Ensuring k3d cluster '$CLUSTER' exists..."
$clusters = (k3d cluster list | Select-String -Pattern "^\s*$CLUSTER\s").Length
if ($clusters -eq 0) {
  k3d cluster create $CLUSTER --agents 1 | Out-Null
} else {
  Write-Host "    Cluster already exists."
}

Write-Host "==> Fixing kubeconfig to use localhost port (avoids host.docker.internal issues)..."
# Find the published API port from the k3d server load balancer container
$lb = docker ps --format "{{.Names}} {{.Ports}}" | Select-String "k3d-$CLUSTER-serverlb"
if (-not $lb) { throw "Could not find k3d load balancer container (k3d-$CLUSTER-serverlb)." }

# Extract first host port mapped to 6443/tcp e.g. 0.0.0.0:54824->6443/tcp
$line = $lb.Line
$match = [regex]::Match($line, "0\.0\.0\.0:(\d+)->6443/tcp")
if (-not $match.Success) {
  # fallback: try any :PORT->6443/tcp
  $match = [regex]::Match($line, ":(\d+)->6443/tcp")
}
if (-not $match.Success) { throw "Could not parse API port from: $line" }
$API_PORT = $match.Groups[1].Value

Write-Host "    Detected API port: $API_PORT"
# Generate kubeconfig and rewrite server to 127.0.0.1:API_PORT
k3d kubeconfig get $CLUSTER | Out-File -Encoding ascii ".\k3d-$CLUSTER.kubeconfig.yaml"
(Get-Content ".\k3d-$CLUSTER.kubeconfig.yaml") `
  -replace 'https://host\.docker\.internal:\d+', "https://127.0.0.1:$API_PORT" `
  | Set-Content -Encoding ascii ".\k3d-$CLUSTER.kubeconfig.fixed.yaml"

$env:KUBECONFIG = "$((Get-Location).Path)\k3d-$CLUSTER.kubeconfig.fixed.yaml"

Write-Host "==> Checking cluster connectivity..."
kubectl get nodes | Out-Host

Write-Host "==> Creating namespace '$NAMESPACE' (if not exists)..."
kubectl get ns $NAMESPACE 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
  kubectl create namespace $NAMESPACE | Out-Null
} else {
  Write-Host "    Namespace already exists."
}

function Apply-And-Wait($file, $kindToWait, $nameToWait) {
  Write-Host "==> Applying $file"
  kubectl apply -f $file | Out-Host
  if ($kindToWait -and $nameToWait) {
    Write-Host "==> Waiting rollout $kindToWait/$nameToWait"
    kubectl -n $NAMESPACE rollout status "$kindToWait/$nameToWait" | Out-Host
  }
}

function Run-Job($jobName, $file) {
  Write-Host "==> Running job: $jobName"
  # If job exists from previous run, delete it to allow re-run
  kubectl -n $NAMESPACE delete job $jobName --ignore-not-found | Out-Null
  kubectl apply -f $file | Out-Host

  Write-Host "==> Waiting job completion: $jobName"
  kubectl -n $NAMESPACE wait --for=condition=complete job/$jobName --timeout=600s | Out-Host

  Write-Host "==> Logs for job/$jobName"
  kubectl -n $NAMESPACE logs job/$jobName | Out-Host
}

# Ensure folders exist
if (-not (Test-Path ".\infra\k8s")) { throw "infra/k8s folder not found. Create infra/k8s/*.yaml first." }

Write-Host "==> Deploying MinIO in Kubernetes..."
Apply-And-Wait ".\infra\k8s\minio.yaml" "deploy" "minio"

Write-Host "==> Initializing MinIO bucket (datalake)..."
Run-Job "minio-init" ".\infra\k8s\minio-init.yaml"

Write-Host "==> Importing local images into k3d cluster..."
k3d image import brewery-extractor -c $CLUSTER | Out-Null
k3d image import brewery-sparkjob -c $CLUSTER | Out-Null
Write-Host "    Imported images: brewery-extractor, brewery-sparkjob"

Write-Host "==> Running pipeline jobs in order..."
Run-Job "extract-to-bronze" ".\infra\k8s\job-extract.yaml"
Run-Job "bronze-to-silver" ".\infra\k8s\job-bronze-to-silver.yaml"
Run-Job "check-silver" ".\infra\k8s\job-check-silver.yaml"
Run-Job "silver-to-gold" ".\infra\k8s\job-silver-to-gold.yaml"
Run-Job "check-gold" ".\infra\k8s\job-check-gold.yaml"

Write-Host "`n✅ DONE. Kubernetes mode pipeline finished successfully."
Write-Host "Tip: To open MinIO console: kubectl -n $NAMESPACE port-forward svc/minio 9001:9001"