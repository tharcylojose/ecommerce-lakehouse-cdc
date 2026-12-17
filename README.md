# E-commerce Lakehouse & CDC Platform

![Python](https://img.shields.io/badge/Python-3.12+-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL_16-WAL_Logical-4169E1?logo=postgresql&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB_7-ReplicaSet_Oplog-47A248?logo=mongodb&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-KRaft_Mode-231F20?logo=apachekafka&logoColor=white)
![Debezium](https://img.shields.io/badge/Debezium_2.7-Real--Time_CDC-FF6600)
![Tests](https://img.shields.io/badge/Tests-Pytest_%2B_Ruff-2EA44F?logo=pytest&logoColor=white)

Plataforma de Engenharia de Dados para um ecossistema de e-commerce que combina **Polyglot Persistence** (transações relacionais no PostgreSQL e eventos semiestruturados no MongoDB), captura de mudanças em tempo real (**CDC com Debezium + Apache Kafka KRaft**) e modelagem analítica em arquitetura **Data Lakehouse**.

---

## Camada OLTP Poliglota em Execução

![FastAPI OLTP Swagger Live](docs/lakehouse-fastapi-live.png)

> Execução real do endpoint `GET /stats/oltp` consolidando transações em **PostgreSQL 16 (`wal_level=logical`)** e eventos de clickstream/caos em **MongoDB 7 (`Replica Set rs0`)**.

---

## Arquitetura (OLTP Poliglota + Streaming CDC)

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
        UI["Redpanda Console (:8085)"]
    end

    Sim -->|" Pedidos, Clientes e Mutações SCD2 "| API
    Sim -->|" Clickstream, Reviews e Eventos Anômalos "| API
    API -->|" SQLAlchemy Async "| PG
    API -->|" Motor Async "| MG
    PG -->|" Replication Slot (before + after) "| DBZ
    MG -->|" Oplog Stream "| DBZ
    DBZ -->|" JSON Envelopes "| KF
    KF --> UI
```

---

## Stack Tecnológica

| Camada | Tecnologia | Papel no Projeto |
| :--- | :--- | :--- |
| **API Transacional** | FastAPI + Pydantic v2 | Validação de contratos na borda, rotas assíncronas e telemetria operacional |
| **OLTP Relacional** | PostgreSQL 16 | Dados transacionais (`clientes`, `produtos`, `pedidos`, `itens_pedido`) com `wal_level=logical` |
| **OLTP NoSQL** | MongoDB 7 (`rs0`) | Clickstream de navegação e avaliações com atributos variáveis por categoria de produto |
| **Change Data Capture** | Debezium Connect 2.7 | Captura não-intrusiva de `INSERT`, `UPDATE` e `DELETE` via `pgoutput` e Mongo *Change Streams* |
| **Streaming Broker** | Apache Kafka 3.8 (KRaft) | Barramento de eventos distribuído operando sem Zookeeper, com *Dual Listeners* e limites de JVM |
| **Observabilidade Kafka** | Redpanda Console | Inspeção visual em tempo real de tópicos CDC, partições, *offsets* e saúde dos conectores |
| **Simulador & Caos** | Python + HTTPX + Faker | Geração contínua de funil de vendas, reajustes para histórico temporal (SCD2) e anomalias |
| **Qualidade & DevEx** | Pytest + Ruff + Docker | Testes de contratos, parser CDC e integração ponta a ponta em tempo real |

---

## Decisões de Engenharia Aplicadas

- **CDC Desacoplado (Zero Dual-Writes):** A API transacional grava exclusivamente nos bancos OLTP; toda propagação para o barramento analítico acontece via leitura assíncrona dos logs de transação (*PostgreSQL WAL* e *MongoDB Oplog*), eliminando acoplamento e inconsistências de escrita dupla.
- **Captura Completa de Estado (`before` + `after`):** As tabelas relacionais operam com `REPLICA IDENTITY FULL` e `decimal.handling.mode=double`, entregando valores monetários legíveis e permitindo auditar exatamente o valor anterior e o novo em cada reajuste de preço ou mudança cadastral.
- **Registro Idempotente de Conectores:** Um serviço de inicialização provisiona os conectores via `PUT /connectors/{name}/config` na REST API do Kafka Connect, suportando criação e atualização declarativa sem conflitos `HTTP 409`.
- **Otimização de Memória (KRaft + Go UI):** O Kafka roda em modo **KRaft** (eliminando o Zookeeper), com *heap* JVM controlada (`-Xmx512m` no broker e `-Xmx640m` no Connect), acompanhado pelo *Redpanda Console* em Go (~35 MB de RAM).
- **Consistência Transacional & Modo Caos:** Pedidos utilizam `SELECT ... FOR UPDATE` em lote evitando queries N+1, enquanto `/eventos/legacy-webhook` injeta anomalias controladas no MongoDB *schemaless* para validação de *Data Quality Gates* a jusante.

---

## Como Executar

### Pré-requisitos
- Docker Desktop ativo
- Python 3.11+ (opcional, apenas para rodar a suíte `pytest` localmente)

### Subindo OLTP + Streaming CDC completo

No **Windows PowerShell**:

```powershell
# Sobe Postgres, Mongo rs0, FastAPI, Kafka KRaft, Debezium Connect, Console UI e Simulador
./tasks.ps1 up-cdc

# Verifica se os conectores CDC (Postgres e Mongo) estão RUNNING
./tasks.ps1 cdc-status

# Consulta saúde da API e estatísticas OLTP
./tasks.ps1 health
./tasks.ps1 status
```

No **Linux / macOS / WSL**:

```bash
make up-cdc
make cdc-status
make status
```

### Interfaces disponíveis localmente
- **Swagger UI (FastAPI):** `http://localhost:8000/docs`
- **Redpanda Console (Tópicos Kafka & Conectores Debezium):** `http://localhost:8085`
- **Debezium Connect REST API:** `http://localhost:8083/connectors`

---

## Testes e Qualidade de Código

```powershell
./tasks.ps1 lint    # Análise estática e formatação com Ruff
./tasks.ps1 test    # Suíte unitária e de integração em tempo real (OLTP + CDC)
```
