# ADR 0004: Orquestração Airflow `LocalExecutor` com `dbt_venv` Isolado e Leitura Analítica Lock-Free via S3

- **Status:** Aceito
- **Data:** 2026-12

## Contexto

Orquestrar `dbt-duckdb` dentro do **Apache Airflow 2.10** e servir um painel analítico concorrente em **Streamlit** apresenta três desafios reais de engenharia:
1. Conflito de dependências Python entre `apache-airflow` (`protobuf < 6.0`) e `dbt-core` moderno (`protobuf >= 6.0`).
2. Bloqueio de escrita (*single-writer file lock*) caso duas DAG runs ou o dashboard Streamlit tentem acessar simultaneamente o mesmo arquivo `.duckdb`.
3. Necessidade de interromper o pipeline antes de contaminar `snapshots` SCD Tipo 2 caso ocorra falha de qualidade na camada Silver.

## Decisão

1. Executar o **Apache Airflow 2.10** com **`LocalExecutor`** apoiado em banco PostgreSQL dedicado (`airflow_meta`) e instalar o `dbt-duckdb` em um **virtualenv isolado (`/opt/airflow/dbt_venv`)** dentro da imagem Docker.
2. Configurar a DAG `lakehouse_medallion_pipeline` com `max_active_runs=1`, `catchup=False` e `TaskGroups` intercalados por *Circuit Breakers* (`dbt_test_silver_gate` antes de `dbt_snapshot_scd2`, e `dbt_test_gold_gate` antes da publicação).
3. Desacoplar armazenamento de estado e leitura analítica (**Lock-Free Serving**):
   - O Airflow persiste o estado interno dos snapshots SCD2 em volume Linux dedicado (`airflow_duckdb_state`) e exporta as tabelas consolidadas em Parquet Snappy para `s3://silver` e `s3://gold` (incluindo `gold.pipeline_audit_runs`).
   - O **Streamlit Dashboard** utiliza conexões DuckDB efêmeras em memória (`:memory:` + `httpfs`) lendo diretamente de `s3://gold/*.parquet`.

## Consequências e Trade-offs

- **Positivas:** Zero conflito de bibliotecas no container do Airflow; zero contenção de *file lock* entre orquestrador e múltiplos leitores simultâneos no dashboard; idempotência comprovada em execuções consecutivas via REST API.
- **Negativas / Mitigações:** As leituras do dashboard refletem a última publicação atômica em `s3://gold` (consistência eventual alinhada à janela da DAG, com botão de atualização sob demanda e cache TTL de 20s).
