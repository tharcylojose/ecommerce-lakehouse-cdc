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

Plataforma fim-a-fim de Engenharia de Dados simulando um ecossistema real de e-commerce com **Polyglot Persistence (PostgreSQL 16 + MongoDB 7 Replica Set)**, **CDC em tempo real (Debezium + Kafka KRaft)**, **Data Lakehouse em Parquet no MinIO S3** protegido por **Pandera + DLQ**, modelagem **Medallion (Silver/Gold Star Schema + SCD Tipo 2)** com **dbt + DuckDB**, e orquestração automatizada e idempotente com **Apache Airflow 2.10**.

---

## 🖥️ Camada OLTP Poliglota Rodando na Prática (`FastAPI` + `PG16 WAL` + `MongoDB rs0`)

![FastAPI OLTP Swagger Live](docs/lakehouse-fastapi-live.png)

> Execução real do endpoint `GET /stats/oltp` consolidando transações em **PostgreSQL 16 (`wal_level=logical`)** e eventos de clickstream/caos em **MongoDB 7 (`Replica Set rs0`)**.

---

## Arquitetura Completa (OLTP → CDC → Bronze/DLQ → Airflow + dbt/DuckDB → Gold S3)

```mermaid
flowchart LR
    subgraph OLTP["Polyglot OLTP"]
        Sim["Traffic & Chaos Runner"] --> API["FastAPI Async"]
        API --> PG[("PostgreSQL 16\n(WAL Logical)")]
        API --> MG[("MongoDB 7\n(ReplicaSet rs0)")]
    end

    subgraph CDC["Streaming & CDC"]
        PG -->|" before + after "| DBZ["Debezium 2.7"]
        MG -->|" Change Streams "| DBZ
        DBZ --> KF[("Kafka 3.8 KRaft")]
    end

    subgraph Bronze["Bronze & Quality Gate"]
        KF --> ING["Bronze Ingestor\n(Pandera + PyArrow)"]
        ING -->|" Parquet Snappy "| BRZ[("s3://bronze")]
        ING -->|" Anomalias Caos "| QRT[("s3://quarantine\n+ dlq.cdc.events")]
    end

    subgraph Orch["Orquestração Airflow 2.10 (LocalExecutor)"]
        AF["DAG: lakehouse_medallion_pipeline\n(Sensor -> TaskGroups dbt -> S3 Export -> Audit)"]
    end

    subgraph Medallion["Analytics Engineering (dbt + DuckDB httpfs)"]
        BRZ --> SLV[("s3://silver\n(Deduplicação CDC)")]
        SLV --> SCD["dbt Snapshots\n(SCD Tipo 2)"]
        SLV --> GLD[("s3://gold\n(Star Schema + Audit)")]
        SCD --> GLD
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
| **Transformação & Warehouse** | dbt + DuckDB (`httpfs`) | Deduplicação CDC idempotente, histórico temporal **SCD Tipo 2** e **Star Schema** colunar |
| **Orquestração & Auditoria** | Apache Airflow 2.10 | `LocalExecutor` em PostgreSQL, `TaskGroups`, `max_active_runs=1`, *Quality Gates* e telemetria |
| **Qualidade & CI/CD** | Pytest + dbt test + Ruff + Actions | Validações automatizadas de código, contratos, dupla execução idempotente e CI |

---

## Orquestração Idempotente (DAG `lakehouse_medallion_pipeline`)

1. **`preflight_bronze_sensor`:** Inspeciona a disponibilidade do MinIO S3 e valida a presença de partições Parquet nas 6 entidades da camada Bronze.
2. **`TaskGroup(silver_medallion)`:** Reconstrói de forma idempotente as tabelas Silver deduplicadas e aplica uma barreira de testes (`dbt test --select staging`) antes de permitir avanço para dimensões históricas.
3. **`TaskGroup(scd2_dimensions)`:** Executa `dbt snapshot` rotacionando versões temporais (`valid_from` / `valid_to`) em `snp_clientes_scd2` e `snp_produtos_scd2`.
4. **`TaskGroup(gold_star_schema)`:** Materializa fatos e dimensões Kimball com *Point-in-Time SCD2 Joins* e valida integridade referencial (`relationships`) e unicidade.
5. **`export_medallion_parquet_s3` & `record_pipeline_audit`:** Publica os Parquets analíticos em `s3://silver` e `s3://gold` e registra auditoria de execução (`INSERT OR REPLACE` por `dag_run_id`) em `gold.pipeline_audit_runs`.

---

## 🚀 Como Executar

No **Windows PowerShell**:

```powershell
# 1. Sobe toda a plataforma incluindo Apache Airflow 2.10 (:8088)
./tasks.ps1 up-orchestration

# 2. Dispara uma execução imediata da DAG Medallion via REST API
./tasks.ps1 trigger-dag

# 3. Verifica arquivos Parquet materializados nos buckets bronze, silver, gold e quarantine
./tasks.ps1 lakehouse-status
```

No **Linux / macOS / WSL**:

```bash
make up-orchestration
make trigger-dag
make lakehouse-status
```

### Interfaces disponíveis localmente
- **Apache Airflow Web UI:** `http://localhost:8088` (`admin` / `admin123` — ambiente dev local)
- **MinIO S3 Console (`bronze`, `silver`, `gold`, `quarantine`):** `http://localhost:9001` (`minioadmin` / `minioadmin123`)
- **Redpanda Console (Tópicos Kafka, CDC & DLQ):** `http://localhost:8085`
- **Swagger UI (FastAPI OLTP):** `http://localhost:8000/docs`

---

## Testes e Qualidade de Código

```powershell
./tasks.ps1 lint    # Análise estática e formatação com Ruff
./tasks.ps1 test    # Suíte completa Pytest (OLTP + CDC + Bronze/DLQ + dbt SCD2 + Airflow Idempotency)
```
