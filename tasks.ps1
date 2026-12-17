<#
.SYNOPSIS
    Automação nativa para Windows PowerShell da plataforma E-commerce Lakehouse & CDC.
.EXAMPLE
    ./tasks.ps1 up-cdc
    ./tasks.ps1 cdc-status
    ./tasks.ps1 simulate 20
    ./tasks.ps1 test
#>
param(
    [Parameter(Position = 0)]
    [ValidateSet(
        "up-oltp", "up-core", "up-cdc", "up-cdc-core",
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
        docker compose --profile cdc logs -f
    }
    "down" {
        docker compose --profile oltp --profile cdc down
    }
    "clean" {
        docker compose --profile oltp --profile cdc down -v
    }
    default {
        Write-Host "`nComandos disponíveis (./tasks.ps1 <comando>):" -ForegroundColor Yellow
        Write-Host "  up-oltp       -> Sobe apenas OLTP (Postgres, Mongo rs0, FastAPI e Simulador)"
        Write-Host "  up-cdc        -> Sobe OLTP + CDC Completo (Kafka KRaft, Debezium, UI em :8085 e Simulador)"
        Write-Host "  up-cdc-core   -> Sobe OLTP + CDC (sem simulador em loop infinito)"
        Write-Host "  register-cdc  -> Registra/atualiza conectores Debezium via REST API"
        Write-Host "  cdc-status    -> Exibe saúde das tasks dos conectores Postgres e MongoDB"
        Write-Host "  simulate      -> Dispara lote controlado de jornadas + caos (ex: ./tasks.ps1 simulate 30)"
        Write-Host "  health        -> Verifica saúde da API OLTP"
        Write-Host "  status        -> Mostra contagem ao vivo das tabelas SQL e coleções MongoDB"
        Write-Host "  test          -> Executa a suíte de testes automatizados (pytest)"
        Write-Host "  lint          -> Verifica qualidade e formatação do código (ruff)"
        Write-Host "  down          -> Para e remove os containers"
        Write-Host "  clean         -> Para tudo e apaga os volumes de dados`n"
    }
}
