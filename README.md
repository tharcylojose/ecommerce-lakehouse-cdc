# E-commerce Lakehouse & CDC Platform

Plataforma fim-a-fim de Engenharia de Dados simulando um ecossistema real de e-commerce com **Polyglot Persistence (PostgreSQL + MongoDB)**, **Change Data Capture (Debezium + Kafka KRaft)**, **Data Lakehouse em Parquet (MinIO + DuckDB)**, **Modelagem Dimensional & SCD Tipo 2 (dbt)** e **Orquestração (Airflow)**.

## Status da Construção (Roadmap em 6 Fases)

- [x] **Fase 1:** Fundação OLTP Polyglot (`PostgreSQL 16` + `MongoDB 7 rs0`), API Transacional Assíncrona (`FastAPI`) e Simulador de Tráfego + Modo Caos
- [ ] **Fase 2:** Change Data Capture (CDC) em Tempo Real com `Kafka KRaft` & `Debezium Connect`
- [ ] **Fase 3:** Ingestão Data Lake Bronze (`MinIO Parquet`) + Data Quality Gate (`Pandera`) & Dead Letter Queue (`DLQ`)
- [ ] **Fase 4:** Transformação Medallion & Modelagem Dimensional (`dbt-duckdb` + `SCD Tipo 2`)
- [ ] **Fase 5:** Orquestração Idempotente com `Apache Airflow`
- [ ] **Fase 6:** Dashboard Executivo & Operacional (`Streamlit`), `Pytest`, `GitHub Actions CI` e `ADRs`

## Como executar (Fase 1)

No Windows PowerShell:

```powershell
# Subir bancos OLTP + FastAPI + Simulador contínuo
./tasks.ps1 up-oltp

# Verificar saúde e contagens em tempo real (SQL + NoSQL)
./tasks.ps1 health
./tasks.ps1 status
```

Ou via `Make` (Linux/macOS/WSL):

```bash
make up-oltp
make status
```

Documentação interativa da API (Swagger UI): `http://localhost:8000/docs`
