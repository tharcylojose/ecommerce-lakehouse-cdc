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

Plataforma fim-a-fim de Engenharia de Dados simulando um ecossistema real de e-commerce com **Polyglot Persistence (PostgreSQL 16 + MongoDB 7 Replica Set)**, **CDC em tempo real (Debezium + Kafka KRaft)**, **Data Lakehouse em Parquet no MinIO S3** protegido por **Pandera + DLQ**, e modelagem dimensional **Medallion (Silver/Gold Star Schema + SCD Tipo 2)** com **dbt + DuckDB**.

---

## 🖥️ Camada OLTP Poliglota Rodando na Prática (`FastAPI` + `PG16 WAL` + `MongoDB rs0`)

![FastAPI OLTP Swagger Live](docs/lakehouse-fastapi-live.png)

> Execução real do endpoint `GET /stats/oltp` consolidando transações em **PostgreSQL 16 (`wal_level=logical`)** e eventos de clickstream/caos em **MongoDB 7 (`Replica Set rs0`)**.

---

## Arquitetura Medallion Fim-a-Fim (OLTP → CDC → Bronze/DLQ → Silver → Gold Star Schema)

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

    subgraph Medallion["Analytics Engineering (dbt + DuckDB httpfs)"]
        BRZ --> SLV[("s3://silver\n(Deduplicação CDC + Tombstones)")]
        SLV --> SCD["dbt Snapshots\n(SCD Tipo 2)"]
        SLV --> GLD[("s3://gold\n(Kimball Star Schema)")]
        SCD --> GLD
    end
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
| **Qualidade & CI/CD** | Pytest + dbt test + Ruff + Actions |Mais de 40 validações automatizadas de código, contratos de dados e integridade referencial |

---

## Modelagem Dimensional (Camada Gold — Kimball Star Schema)

- **`dim_clientes` & `dim_produtos` (SCD Tipo 2):** Construídas sobre `dbt snapshots` (`snp_clientes_scd2`, `snp_produtos_scd2`), preservando cada versão histórica de cidade, segmento e preço com `valid_from`, `valid_to` e `eh_versao_atual`. `dim_produtos` integra também nota média e sentimento das avaliações do MongoDB.
- **`dim_calendario`:** Dimensão temporal contínua gerada nativamente no DuckDB com atributos fiscais e indicadores de fim de semana.
- **`fato_pedidos` & `fato_itens_pedido`:** Joins temporais *Point-in-Time SCD2* (`criado_em` dentro da janela `[valid_from, valid_to)`), associando cada compra exatamente ao perfil/preço vigente no instante da transação e calculando margem bruta por item.
- **`fato_funil_conversao` (Fato Poliglota):** Une as sessões de navegação do MongoDB (`page_view → product_view → add_to_cart → checkout`) aos pedidos faturados no PostgreSQL para medir conversão omnichannel real por `utm_source` e `device`.

---

## 🚀 Como Executar

No **Windows PowerShell**:

```powershell
# 1. Sobe OLTP + Kafka/Debezium CDC + MinIO S3 + Bronze Ingestor + Simulador
./tasks.ps1 up-lakehouse

# 2. Executa transformação dbt-duckdb (Silver -> SCD2 Snapshots -> Gold + Testes + Export S3)
./tasks.ps1 dbt-build

# 3. Verifica arquivos Parquet materializados nos buckets bronze, silver, gold e quarantine
./tasks.ps1 lakehouse-status
```

No **Linux / macOS / WSL**:

```bash
make up-lakehouse
make dbt-build
make lakehouse-status
```

### Interfaces disponíveis localmente
- **MinIO S3 Console (`bronze`, `silver`, `gold`, `quarantine`):** `http://localhost:9001` (`minioadmin` / `minioadmin123`)
- **Redpanda Console (Tópicos Kafka, CDC & DLQ):** `http://localhost:8085`
- **Swagger UI (FastAPI OLTP):** `http://localhost:8000/docs`

---

## Testes e Qualidade de Código

```powershell
./tasks.ps1 lint    # Análise estática e formatação com Ruff
./tasks.ps1 test    # Suíte completa Pytest + compilação/integração dbt Medallion & SCD2
```
