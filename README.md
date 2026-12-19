# 🏛️ E-commerce Lakehouse & CDC Platform

[![CI Pipeline](https://github.com/tharcylojose/ecommerce-lakehouse-cdc/actions/workflows/ci.yml/badge.svg)](https://github.com/tharcylojose/ecommerce-lakehouse-cdc/actions/workflows/ci.yml)
[![Portfólio Live](https://img.shields.io/badge/Vídeo_30fps_%26_Mini--Swagger-tharcylojose.github.io-06B6D4)](https://tharcylojose.github.io/#execucao)
![Python](https://img.shields.io/badge/Python-3.12+-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL_16-WAL_Logical-4169E1?logo=postgresql&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB_7-ReplicaSet_Oplog-47A248?logo=mongodb&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-KRaft_Mode-231F20?logo=apachekafka&logoColor=white)
![Debezium](https://img.shields.io/badge/Debezium_2.7-Real--Time_CDC-FF6600)
![MinIO](https://img.shields.io/badge/MinIO_S3-Parquet_%2B_DLQ-C72E49?logo=minio&logoColor=white)
![dbt](https://img.shields.io/badge/dbt_%2B_DuckDB-Medallion_%26_SCD2-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow_2.10-LocalExecutor-017CEE?logo=apacheairflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit_%2B_Plotly-Analytics_%26_DataOps-FF4B4B?logo=streamlit&logoColor=white)

Plataforma completa de Engenharia de Dados fim-a-fim para um ecossistema de e-commerce com **Polyglot Persistence (PostgreSQL 16 + MongoDB 7 Replica Set)**, **CDC em tempo real (Debezium + Apache Kafka KRaft)**, **Data Lakehouse em Parquet no MinIO S3** protegido por **Pandera + Dead Letter Queue**, modelagem dimensional **Medallion (Silver/Gold Star Schema + SCD Tipo 2)** com **dbt + DuckDB**, orquestração idempotente com **Apache Airflow 2.10** e painel executivo/operacional *lock-free* em **Streamlit + Plotly**.

---

## 🖥️ Camada OLTP Poliglota Rodando na Prática (`FastAPI` + `PG16 WAL` + `MongoDB rs0`)

![FastAPI OLTP Swagger Live](docs/lakehouse-fastapi-live.png)

> Execução real do endpoint `GET /stats/oltp` consolidando transações em **PostgreSQL 16 (`wal_level=logical`)** e eventos de clickstream/caos em **MongoDB 7 (`Replica Set rs0`)**.

---

## Arquitetura Fim-a-Fim (11 Containers em ~3,2 GB de RAM)

```mermaid
flowchart LR
    subgraph OLTP["Polyglot OLTP"]
        Sim["Traffic & Chaos Runner"] --> API["FastAPI Async (:8000)"]
        API --> PG[("PostgreSQL 16\n(WAL Logical)")]
        API --> MG[("MongoDB 7\n(ReplicaSet rs0)")]
    end

    subgraph CDC["Streaming & CDC"]
        PG -->|" before + after "| DBZ["Debezium 2.7 (:8083)"]
        MG -->|" Change Streams "| DBZ
        DBZ --> KF[("Kafka 3.8 KRaft (:9092)")]
        KF --> UI["Redpanda Console (:8085)"]
    end

    subgraph Bronze["Bronze & Quality Gate"]
        KF --> ING["Bronze Ingestor\n(Pandera + PyArrow)"]
        ING -->|" Parquet Snappy "| BRZ[("s3://bronze")]
        ING -->|" Poison-Pill Isolation "| QRT[("s3://quarantine\n+ dlq.cdc.events")]
    end

    subgraph Orch["Airflow 2.10 (:8088)"]
        AF["DAG: lakehouse_medallion_pipeline\n(Sensor -> TaskGroups dbt -> Audit)"]
    end

    subgraph Medallion["Analytics Engineering (dbt + DuckDB httpfs)"]
        BRZ --> SLV[("s3://silver")]
        SLV --> SCD["dbt Snapshots\n(SCD Tipo 2)"]
        SLV --> GLD[("s3://gold\n(Star Schema + Audit)")]
        SCD --> GLD
    end

    subgraph Serving["Lock-Free Serving (:8501)"]
        GLD --> ST["Streamlit + Plotly\n(DuckDB :memory: httpfs)"]
        QRT --> ST
    end

    AF -.->|" Orquestra & Testa "| Medallion
```

---

## Stack Tecnológica

| Camada | Tecnologia | Papel no Projeto |
| :--- | :--- | :--- |
| **API Transacional** | FastAPI + Pydantic v2 | Validação de contratos na borda, rotas assíncronas e telemetria operacional |
| **OLTP Relacional & NoSQL** | PostgreSQL 16 + MongoDB 7 | Pedidos/clientes/catálogo (`wal_level=logical`) e clickstream/reviews (`ReplicaSet rs0`) |
| **Streaming & CDC** | Debezium 2.7 + Kafka KRaft | Captura de mudanças em tempo real sem *dual-writes* nem Zookeeper |
| **Data Lake & Quality Gate** | MinIO S3 + Pandera + PyArrow | Ingestão micro-batch em Parquet (Snappy) com *Poison-Pill Isolation* e *Dead Letter Queue* |
| **Transformação & Warehouse** | dbt + DuckDB (`httpfs`) | Deduplicação CDC idempotente, histórico temporal **SCD Tipo 2** e **Star Schema** Kimball |
| **Orquestração & Auditoria** | Apache Airflow 2.10 | `LocalExecutor` em PostgreSQL, `dbt_venv` isolado, `TaskGroups`, *Circuit Breakers* e telemetria |
| **Analytics & DataOps UI** | Streamlit + Plotly + DuckDB | Painel *lock-free* com funil omnichannel, auditoria SCD Tipo 2 e inspetor forense da DLQ |
| **Qualidade & CI/CD** | Pytest + dbt test + Ruff + Actions | 27 testes automatizados Pytest + 55 testes de contrato dbt + pipeline CI em cada PR |

---

## Architecture Decision Records (ADRs)

Todas as escolhas arquiteturais e seus *trade-offs* estão documentados formalmente em `docs/adr/`:

1. **[ADR 0001](docs/adr/0001-polyglot-oltp-and-log-based-cdc.md):** Polyglot Persistence OLTP Integrado via Log-Based CDC (Debezium + Kafka KRaft)
2. **[ADR 0002](docs/adr/0002-microbatch-parquet-and-pandera-dlq.md):** Ingestão Micro-Batch em Parquet (Snappy) com Poison-Pill Isolation (Pandera + DLQ)
3. **[ADR 0003](docs/adr/0003-duckdb-dbt-medallion-and-scd2.md):** Arquitetura Medallion, Star Schema Kimball e SCD Tipo 2 com dbt + DuckDB (`httpfs`)
4. **[ADR 0004](docs/adr/0004-lockfree-s3-orchestration-airflow.md):** Orquestração Airflow `LocalExecutor` com `dbt_venv` Isolado e Leitura Lock-Free via S3

---

## 🚀 Como Executar (Subida em 1 Comando)

No **Windows PowerShell**:

```powershell
# Sobe TODA a plataforma (11 containers: OLTP + CDC + MinIO/DLQ + Airflow + Dashboard Streamlit)
./tasks.ps1 up-full

# Dispara uma execução imediata da DAG Medallion no Airflow via REST API
./tasks.ps1 trigger-dag

# Inspeciona volume dos buckets s3://bronze, silver, gold e quarantine
./tasks.ps1 lakehouse-status
```

No **Linux / macOS / WSL**:

```bash
make up-full
make trigger-dag
make lakehouse-status
```

### Interfaces Locais da Plataforma
- **Streamlit Executive & DataOps Dashboard:** `http://localhost:8501`
- **Apache Airflow 2.10 Web UI:** `http://localhost:8088` (`admin` / `admin123` — dev local)
- **MinIO S3 Console (`bronze`, `silver`, `gold`, `quarantine`):** `http://localhost:9001` (`minioadmin` / `minioadmin123`)
- **Redpanda Console (Tópicos Kafka, CDC & DLQ):** `http://localhost:8085`
- **FastAPI OLTP Swagger UI:** `http://localhost:8000/docs`

---

## Testes e Qualidade de Código

```powershell
./tasks.ps1 lint    # Análise estática e formatação com Ruff
./tasks.ps1 test    # Suíte completa Pytest (27 testes unitários, contratos, SCD2, Airflow e Dashboard)
```
