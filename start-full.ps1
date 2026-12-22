param([switch]$Stop, [switch]$Simulate)

$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
$composeOptions = @('--env-file', '.env')
if (Test-Path -LiteralPath '.env.local') {
    $composeOptions += @('--env-file', '.env.local')
}

function Invoke-PipelineCompose {
    & docker compose @composeOptions @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose failed: $args. Check Docker Desktop and 'docker compose ps -a'."
    }
}

Invoke-PipelineCompose config --quiet
if ($Stop) {
    Invoke-PipelineCompose --profile simulation down
    exit 0
}

Write-Host 'Building the application, pipeline and Airflow images...'
Invoke-PipelineCompose build backend frontend lakehouse-prepare airflow
Invoke-PipelineCompose up -d --wait postgres minio kafka kafka-connect

# CDC grants require all seven tables to exist before creating the publication.
Invoke-PipelineCompose run --rm --no-deps backend uv run --no-sync alembic upgrade head
Invoke-PipelineCompose run --rm --no-deps backend uv run --no-sync python -m scripts.seed_database
Invoke-PipelineCompose run --rm --no-deps cdc-prepare
Invoke-PipelineCompose run --rm --no-deps cdc-register
Invoke-PipelineCompose up -d --wait backend frontend kafka-ui grafana

Write-Host 'Loading the local CSV or downloading the public Kaggle dataset...'
Invoke-PipelineCompose run --rm --no-deps lakehouse-prepare
Invoke-PipelineCompose run --rm --no-deps etl
Invoke-PipelineCompose up -d --wait spark-master spark-worker
Invoke-PipelineCompose up -d --wait --no-deps --wait-timeout 900 spark-lakehouse
Invoke-PipelineCompose up -d --wait --no-deps airflow

Write-Host 'Training the delay model from historical Silver data...'
Invoke-PipelineCompose exec -T airflow python -m ml.train
if ($Simulate) {
    Write-Host 'Starting simulated orders for 30 minutes...'
    Invoke-PipelineCompose --profile simulation up -d --no-deps simulator
}
Invoke-PipelineCompose ps
Write-Host 'Airflow schedules reconciliation every five minutes. Wait for sync_analytics before checking Grafana.'
