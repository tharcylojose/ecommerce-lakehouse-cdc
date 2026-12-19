<#
.SYNOPSIS
    Automação nativa para Windows PowerShell da plataforma E-commerce Lakehouse & CDC.
.EXAMPLE
    ./tasks.ps1 up-full
    ./tasks.ps1 trigger-dag
    ./tasks.ps1 lakehouse-status
    ./tasks.ps1 test
#>
param(
    [Parameter(Position = 0)]
    [ValidateSet(
        "up-full", "up-dashboard",
        "up-oltp", "up-core", "up-cdc", "up-cdc-core",
        "up-lakehouse", "up-orchestration", "trigger-dag",
        "ingest-bronze", "lakehouse-status",
        "dbt-build", "dbt-parse",
        "register-cdc", "cdc-status",
        "simulate", "status", "health", "test", "lint", "logs", "down", "clean", "help"
    )]
    [string]$Task = "help",

    [Parameter(Position = 1)]
    [int]$Cycles = 25
)

$ErrorActionPreference = "Stop"

switch ($Task) {
    "up-full" {
        Write-Host "Subindo PLATAFORMA COMPLETA (11 containers: OLTP + CDC + MinIO/DLQ + Airflow + Streamlit)..." -ForegroundColor Cyan
        docker compose --profile full up -d --build
    }
    "up-dashboard" {
        Write-Host "Subindo Dashboard Executivo & DataOps Streamlit (:8501)..." -ForegroundColor Cyan
        docker compose --profile viz up -d --build dashboard
    }
    "up-oltp" {
        Write-Host "Subindo camada OLTP completa (PostgreSQL + MongoDB rs0 + FastAPI + Simulator)..." -ForegroundColor Cyan
        docker compose --profile oltp up -d --build
    }
    "up-core" {
        Write-Host "Subindo bancos OLTP + FastAPI (sem simulador contínuo)..." -ForegroundColor Cyan
        docker compose up -d --build postgres mongo mongo-init-replica api
    }
    "up-cdc" {
        Write-Host "Subindo OLTP + Streaming CDC completo (Kafka KRaft + Debezium + Console UI + Simulator)..." -ForegroundColor Cyan
        docker compose --profile cdc up -d --build
    }
    "up-cdc-core" {
        Write-Host "Subindo OLTP + Streaming CDC (sem simulador contínuo)..." -ForegroundColor Cyan
        docker compose --profile cdc up -d --build postgres mongo mongo-init-replica api kafka debezium-connect debezium-init-connectors kafka-ui
    }
    "up-lakehouse" {
        Write-Host "Subindo OLTP + CDC + Lakehouse Bronze (MinIO S3 + Pandera Gate + DLQ + Simulator)..." -ForegroundColor Cyan
        docker compose --profile lakehouse up -d --build
    }
    "up-orchestration" {
        Write-Host "Subindo stack com Orquestração Apache Airflow 2.10 (:8088)..." -ForegroundColor Cyan
        docker compose --profile orchestration up -d --build
    }
    "trigger-dag" {
        $pair = "admin:admin123"
        $encoded = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes($pair))
        $headers = @{ Authorization = "Basic $encoded"; "Content-Type" = "application/json" }
        Invoke-RestMethod -Method Post -Uri "http://localhost:8088/api/v1/dags/lakehouse_medallion_pipeline/dagRuns" -Headers $headers -Body "{}" | ConvertTo-Json -Depth 5
    }
    "ingest-bronze" {
        Write-Host "Executando ciclo controlado (--drain) do Bronze Ingestor..." -ForegroundColor Cyan
        docker compose --profile lakehouse run --rm --no-deps bronze-ingestor python ingestor.py --drain
    }
    "lakehouse-status" {
        if (Test-Path ".venv\Scripts\python.exe") {
            .\.venv\Scripts\python.exe infra/minio/init_buckets.py --status-only
        } else {
            python infra/minio/init_buckets.py --status-only
        }
    }
    "dbt-build" {
        Write-Host "Executando pipeline Medallion dbt-duckdb (Silver -> SCD2 Snapshots -> Gold Star Schema -> Export MinIO)..." -ForegroundColor Cyan
        if (Test-Path ".venv\Scripts\python.exe") {
            .\.venv\Scripts\python.exe lakehouse_dbt/run_medallion.py
        } else {
            python lakehouse_dbt/run_medallion.py
        }
    }
    "dbt-parse" {
        if (Test-Path ".venv\Scripts\dbt.exe") {
            .\.venv\Scripts\dbt.exe parse --target ci --profiles-dir lakehouse_dbt --project-dir lakehouse_dbt
        } else {
            dbt parse --target ci --profiles-dir lakehouse_dbt --project-dir lakehouse_dbt
        }
    }
    "register-cdc" {
        python infra/debezium/register_connectors.py
    }
    "cdc-status" {
        python infra/debezium/register_connectors.py --status-only
    }
    "simulate" {
        Write-Host "Executando lote controlado de $Cycles jornadas no simulador..." -ForegroundColor Cyan
        docker compose run --rm --no-deps simulator python runner.py --cycles $Cycles
    }
    "health" {
        Invoke-RestMethod -Uri "http://localhost:8000/health" | ConvertTo-Json -Depth 5
    }
    "status" {
        Invoke-RestMethod -Uri "http://localhost:8000/stats/oltp" | ConvertTo-Json -Depth 5
    }
    "test" {
        if (Test-Path ".venv\Scripts\pytest.exe") {
            .\.venv\Scripts\pytest.exe -v
        } else {
            python -m pytest -v
        }
    }
    "lint" {
        if (Test-Path ".venv\Scripts\ruff.exe") {
            .\.venv\Scripts\ruff.exe check .
        } else {
            python -m ruff check .
        }
    }
    "logs" {
        docker compose --profile full logs -f
    }
    "down" {
        docker compose --profile oltp --profile cdc --profile lakehouse --profile orchestration --profile viz --profile full down
    }
    "clean" {
        docker compose --profile oltp --profile cdc --profile lakehouse --profile orchestration --profile viz --profile full down -v
    }
    default {
        Write-Host "`nComandos disponíveis (./tasks.ps1 <comando>):" -ForegroundColor Yellow
        Write-Host "  up-full          -> Sobe TODA a plataforma (11 containers, incluindo Airflow :8088 e Streamlit :8501)"
        Write-Host "  up-dashboard     -> Sobe/atualiza apenas o container do Dashboard Streamlit (:8501)"
        Write-Host "  trigger-dag      -> Dispara execução imediata da DAG Medallion via REST API"
        Write-Host "  dbt-build        -> Executa dbt localmente e exporta Parquet ao MinIO"
        Write-Host "  lakehouse-status -> Lista contagem de arquivos e volume nos buckets do MinIO"
        Write-Host "  cdc-status       -> Exibe saúde das tasks dos conectores Postgres e MongoDB"
        Write-Host "  test / lint      -> Executa pytest (27 testes) e ruff"
        Write-Host "  down / clean     -> Para containers (clean também remove volumes)`n"
    }
}
