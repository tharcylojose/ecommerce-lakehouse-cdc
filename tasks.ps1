<#
.SYNOPSIS
    Automação nativa para Windows PowerShell da plataforma E-commerce Lakehouse & CDC.
.EXAMPLE
    ./tasks.ps1 up-lakehouse
    ./tasks.ps1 dbt-build
    ./tasks.ps1 lakehouse-status
    ./tasks.ps1 test
#>
param(
    [Parameter(Position = 0)]
    [ValidateSet(
        "up-oltp", "up-core", "up-cdc", "up-cdc-core",
        "up-lakehouse", "ingest-bronze", "lakehouse-status",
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
        docker compose --profile lakehouse logs -f
    }
    "down" {
        docker compose --profile oltp --profile cdc --profile lakehouse down
    }
    "clean" {
        docker compose --profile oltp --profile cdc --profile lakehouse down -v
    }
    default {
        Write-Host "`nComandos disponíveis (./tasks.ps1 <comando>):" -ForegroundColor Yellow
        Write-Host "  up-lakehouse     -> Sobe toda a stack OLTP + CDC + MinIO S3 + Bronze Ingestor"
        Write-Host "  dbt-build        -> Executa dbt (Silver + Snapshots SCD2 + Gold Star Schema + Testes) e exporta Parquet ao MinIO"
        Write-Host "  lakehouse-status -> Lista contagem de arquivos e volume em s3://bronze, silver, gold e quarantine"
        Write-Host "  cdc-status       -> Exibe saúde das tasks dos conectores Postgres e MongoDB"
        Write-Host "  simulate         -> Dispara lote controlado de jornadas + caos (ex: ./tasks.ps1 simulate 30)"
        Write-Host "  health / status  -> Verifica saúde da API e contagens OLTP"
        Write-Host "  test / lint      -> Executa pytest e ruff"
        Write-Host "  down / clean     -> Para containers (clean também remove volumes)`n"
    }
}
