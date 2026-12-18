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
![Pandera](https://img.shields.io/badge/Pandera-Data_Quality_Gate-6E40C9)

Plataforma fim-a-fim de Engenharia de Dados simulando um ecossistema real de e-commerce com **Polyglot Persistence (PostgreSQL 16 + MongoDB 7 Replica Set)**, captura de mudanças em tempo real (**CDC com Debezium + Apache Kafka KRaft**) e **Data Lakehouse em Parquet no MinIO S3** protegido por contratos **Pandera** e **Dead Letter Queue (DLQ)**.

---

## 🖥️ Camada OLTP Poliglota Rodando na Prática (`FastAPI` + `PG16 WAL` + `MongoDB rs0`)

![FastAPI OLTP Swagger Live](docs/lakehouse-fastapi-live.png)

> Execução real do endpoint `GET /stats/oltp` consolidando transações em **PostgreSQL 16 (`wal_level=logical`)** e eventos de clickstream/caos em **MongoDB 7 (`Replica Set rs0`)**.

---

## Arquitetura (OLTP Poliglota + Streaming CDC + Data Lakehouse Bronze & DLQ)

```mermaid
flowchart LR
    subgraph Traffic["Simulação de Jornada & Caos"]
        Sim["Traffic & Chaos Runner"]
    end

    subgraph App["Camada de Aplicação"]
        API["FastAPI Assíncrona"]
    end

    subgraph OLTP["Polyglot Persistence (OLTP)"]
        PG[("PostgreSQL 16\n(WAL Logical + pgoutput)")]
        MG[("MongoDB 7\n(ReplicaSet rs0 + Change Streams)")]
    end

    subgraph CDC["Streaming & Change Data Capture"]
        DBZ["Debezium Connect 2.7"]
        KF[("Apache Kafka 3.8\n(KRaft - Sem Zookeeper)")]
        DLQ_T[("Tópico Kafka\ndlq.cdc.events")]
        UI["Redpanda Console (:8085)"]
    end

    subgraph Lake["Data Lakehouse S3 (MinIO + Pandera Gate)"]
        ING["Bronze Micro-Batch Ingestor\n(Pandera + PyArrow)"]
        BRZ[("s3://bronze\n(Parquet Snappy Hive-Partitioned)")]
        QRT[("s3://quarantine\n(Forensic JSONL)")]
    end

    Sim -->|" Pedidos, Clientes e Mutações SCD2 "| API
    Sim -->|" Clickstream, Reviews e Caos (8%) "| API
    API --> PG
    API --> MG
    PG -->|" before + after "| DBZ
    MG -->|" Oplog Stream "| DBZ
    DBZ --> KF
    KF --> UI
    KF -->|" Manual Offset Commit "| ING
    ING -->|" Linhas Íntegras "| BRZ
    ING -->|" Poison-Pill Isolation "| QRT
    ING -->|" Alerta DLQ "| DLQ_T
```

---

## Stack Tecnológica

| Camada | Tecnologia | Papel no Projeto |
| :--- | :--- | :--- |
| **API Transacional** | FastAPI + Pydantic v2 | Validação de contratos na borda, rotas assíncronas e telemetria operacional |
| **OLTP Relacional** | PostgreSQL 16 | Dados transacionais (`clientes`, `produtos`, `pedidos`, `itens_pedido`) com `wal_level=logical` |
| **OLTP NoSQL** | MongoDB 7 (`rs0`) | Clickstream de navegação e avaliações com atributos variáveis por categoria de produto |
| **Change Data Capture** | Debezium Connect 2.7 | Captura não-intrusiva de `INSERT`, `UPDATE` e `DELETE` via `pgoutput` e Mongo *Change Streams* |
| **Streaming Broker** | Apache Kafka 3.8 (KRaft) | Barramento de eventos distribuído sem Zookeeper + tópico dedicado `dlq.cdc.events` |
| **Object Storage S3** | MinIO | Data Lakehouse compatível com AWS S3 separado nos buckets `bronze`, `silver`, `gold` e `quarantine` |
| **Data Quality & Formato** | Pandera + PyArrow | Validação vetorial em nível de linha (*lazy*), isolamento de *poison pills* e escrita colunar Parquet (Snappy) |
| **Qualidade & CI/CD** | Pytest + Ruff + GitHub Actions | Testes de contratos, parser CDC, roundtrip Parquet, quarentena DLQ e pipeline CI automatizado |

---

## Decisões de Engenharia Aplicadas

- **Micro-Batching & Commit Manual Síncrono (`At-Least-Once`):** O consumidor Bronze opera com `enable.auto.commit=False`, acumulando micro-lotes para evitar o *Small Files Problem* no Object Storage e só confirmando o *offset* no Kafka após a gravação atômica no MinIO S3 e na DLQ.
- **Poison-Pill Isolation com Pandera:** Em vez de travar o lote inteiro ao encontrar dados sujos vindos do MongoDB *schemaless*, a validação `lazy=True` separa exatamente os índices reprovados, desviando anomalias para `s3://quarantine` e `dlq.cdc.events` com o rastreio da coluna e regra violada.
- **Schemas PyArrow Explícitos & Particionamento Hive:** Todos os arquivos Parquet na camada Bronze seguem schemas colunares estritos (`ARROW_SCHEMAS`) comprimidos com *Snappy* e particionados em `source=.../entity=.../dt=YYYY-MM-DD/`, preservando metadados CDC (`_cdc_op`, `_cdc_ts_ms`, `_before_json`) e suportando *tombstones* de exclusão lógica.
- **CDC Desacoplado (`before` + `after`) & Baixo Footprint de RAM:** `REPLICA IDENTITY FULL` no Postgres, *Change Streams* no MongoDB e Kafka em modo **KRaft** com limites explícitos de JVM.

---

## 🚀 Como Executar

### Subindo OLTP + CDC + Lakehouse Bronze Completo

No **Windows PowerShell**:

```powershell
# Sobe Postgres, Mongo rs0, FastAPI, Kafka KRaft, Debezium, MinIO S3, Bronze Ingestor e Simulador
./tasks.ps1 up-lakehouse

# Consulta volume e quantidade de arquivos Parquet / Quarentena nos buckets do MinIO
./tasks.ps1 lakehouse-status

# Verifica conectores CDC e estatísticas OLTP
./tasks.ps1 cdc-status
./tasks.ps1 status
```

No **Linux / macOS / WSL**:

```bash
make up-lakehouse
make lakehouse-status
make cdc-status
```

### Interfaces disponíveis localmente
- **MinIO S3 Console (Buckets Bronze & Quarantine):** `http://localhost:9001` (`minioadmin` / `minioadmin123`)
- **Redpanda Console (Tópicos Kafka, CDC & DLQ):** `http://localhost:8085`
- **Swagger UI (FastAPI OLTP):** `http://localhost:8000/docs`
- **Debezium Connect REST API:** `http://localhost:8083/connectors`

---

## Testes e Qualidade de Código

```powershell
./tasks.ps1 lint    # Análise estática e formatação com Ruff
./tasks.ps1 test    # Suíte unitária e de integração ao vivo (OLTP + CDC + Bronze Parquet & DLQ)
```
