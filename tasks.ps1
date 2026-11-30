<#
.SYNOPSIS
    Automação nativa para Windows PowerShell da plataforma E-commerce Lakehouse & CDC.
.EXAMPLE
    ./tasks.ps1 up-oltp
    ./tasks.ps1 simulate
    ./tasks.ps1 status
    ./tasks.ps1 test
#>
param(
    [Parameter(Position = 0)]
    [ValidateSet("up-oltp", "up-core", "simulate", "status", "health", "test", "lint", "logs", "down", "clean", "help")]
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
        docker compose --profile oltp logs -f
    }
    "down" {
        docker compose --profile oltp down
    }
    "clean" {
        docker compose --profile oltp down -v
    }
    default {
        Write-Host "`nComandos disponíveis (./tasks.ps1 <comando>):" -ForegroundColor Yellow
        Write-Host "  up-oltp   -> Sobe Postgres, Mongo rs0, FastAPI e Simulador contínuo"
        Write-Host "  up-core   -> Sobe Postgres, Mongo rs0 e FastAPI (sem simulador em loop)"
        Write-Host "  simulate  -> Dispara lote controlado de jornadas + caos (ex: ./tasks.ps1 simulate 30)"
        Write-Host "  health    -> Verifica saúde da API e conexões SQL/NoSQL"
        Write-Host "  status    -> Mostra contagem ao vivo das tabelas SQL e coleções MongoDB"
        Write-Host "  test      -> Executa a suíte de testes automatizados (pytest)"
        Write-Host "  lint      -> Verifica qualidade e formatação do código (ruff)"
        Write-Host "  logs      -> Acompanha os logs dos serviços em tempo real"
        Write-Host "  down      -> Para e remove os containers"
        Write-Host "  clean     -> Para tudo e apaga os volumes de dados`n"
    }
}
