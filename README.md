# E-commerce Lakehouse & CDC Platform

![Python](https://img.shields.io/badge/Python-3.12+-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL_16-WAL_Logical-4169E1?logo=postgresql&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB_7-ReplicaSet_Oplog-47A248?logo=mongodb&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Tests](https://img.shields.io/badge/Tests-Pytest_%2B_Ruff-2EA44F?logo=pytest&logoColor=white)

Plataforma de Engenharia de Dados para um ecossistema de e-commerce que combina **Polyglot Persistence** (transações relacionais no PostgreSQL e eventos semiestruturados no MongoDB), captura de mudanças em tempo real (**CDC**) e modelagem analítica em arquitetura **Data Lakehouse**.

---

## Camada OLTP Poliglota em Execução

![FastAPI OLTP Swagger Live](docs/lakehouse-fastapi-live.png)

> Execução real do endpoint `GET /stats/oltp` consolidando transações em **PostgreSQL 16 (`wal_level=logical`)** e eventos de clickstream/caos em **MongoDB 7 (`Replica Set rs0`)**.

---

## Arquitetura (Camada Transacional & Prontidão CDC)

```mermaid
flowchart LR
    subgraph Traffic["Simulação de Jornada & Caos"]
        Sim["Traffic & Chaos Runner"]
    end

    subgraph App["Camada de Aplicação"]
        API["FastAPI Assíncrona"]
    end

    subgraph OLTP["Polyglot Persistence (OLTP)"]
        PG[("PostgreSQL 16\n(WAL Logical + Publication)")]
        MG[("MongoDB 7\n(ReplicaSet rs0 + Oplog)")]
    end

    Sim -->|" Pedidos, Clientes e Mutações SCD2 "| API
    Sim -->|" Clickstream, Reviews e Eventos Anômalos "| API
    API -->|" SQLAlchemy Async (asyncpg) "| PG
    API -->|" Motor Async "| MG
```

---

## Stack Tecnológica

| Camada | Tecnologia | Papel no Projeto |
| :--- | :--- | :--- |
| **API Transacional** | FastAPI + Pydantic v2 | Validação de contratos na borda, rotas assíncronas e telemetria operacional |
| **OLTP Relacional** | PostgreSQL 16 | Dados transacionais (`clientes`, `produtos`, `pedidos`, `itens_pedido`) com `wal_level=logical` |
| **OLTP NoSQL** | MongoDB 7 (`rs0`) | Clickstream de navegação e avaliações com atributos variáveis por categoria de produto |
| **Simulador & Caos** | Python + HTTPX + Faker | Geração contínua de funil de vendas, reajustes para histórico temporal (SCD2) e anomalias |
| **Qualidade & DevEx** | Pytest + Ruff + Docker | Testes de contratos e integração, linting automatizado e ambientes isolados |

---

## Decisões de Engenharia Aplicadas

- **Prontidão nativa para CDC:** As tabelas do PostgreSQL utilizam `REPLICA IDENTITY FULL` e publicação lógica (`dbz_ecommerce_pub`), garantindo a emissão completa dos estados anterior e posterior (`before`/`after`) em operações de `UPDATE` e `DELETE`. O MongoDB opera em *Replica Set* (`rs0`) com *Oplog* ativo e cache *WiredTiger* ajustado para baixo consumo de memória.
- **Consistência transacional sem N+1:** O fechamento de pedidos utiliza `SELECT ... FOR UPDATE` em lote para travar e validar o estoque de todos os itens do carrinho em uma única consulta atômica, calculando totais monetários com precisão `Decimal`.
- **Gatilhos de Dimensões Lentamente Mutáveis (SCD Tipo 2):** Mutações controladas de endereço/segmento de clientes e reajustes dinâmicos de preços geram histórico real de alterações cadastrais.
- **Injeção de Anomalias (Modo Caos):** Além das rotas validadas, um endpoint dedicado (`/eventos/legacy-webhook`) simula integrações legadas gravando documentos sem validação estrita no banco NoSQL *schemaless*, servindo de insumo real para barreiras de qualidade de dados e *Dead Letter Queues*.

---

## Como Executar

### Pré-requisitos
- Docker Desktop ativo
- Python 3.11+ (opcional, apenas para rodar testes fora do container)

### Subindo o ambiente

No **Windows PowerShell**:

```powershell
# Sobe PostgreSQL, MongoDB ReplicaSet, FastAPI e Simulador contínuo
./tasks.ps1 up-oltp

# Consulta saúde dos serviços e métricas em tempo real (SQL + NoSQL)
./tasks.ps1 health
./tasks.ps1 status

# Dispara manualmente um lote controlado de 25 jornadas
./tasks.ps1 simulate 25
```

No **Linux / macOS / WSL**:

```bash
make up-oltp
make status
make simulate
```

A documentação interativa da API (Swagger UI) fica disponível em `http://localhost:8000/docs`.

---

## Testes e Qualidade de Código

```powershell
./tasks.ps1 lint    # Análise estática e formatação com Ruff
./tasks.ps1 test    # Suíte unitária e de integração com Pytest
```
