# ADR 0003: Arquitetura Medallion, Star Schema Kimball e SCD Tipo 2 com dbt + DuckDB (`httpfs`)

- **Status:** Aceito
- **Data:** 2026-12

## Contexto

Os arquivos Parquet da camada Bronze são *append-only* e contêm múltiplas mutações CDC para uma mesma chave primária (`r`, `c`, `u`, `d`). Além disso, análises históricas de receita e comportamento exigem preservar versões passadas de preços e perfis de clientes (**SCD Tipo 2**) e cruzar jornadas de navegação do MongoDB com vendas do PostgreSQL, mantendo baixo custo computacional (execução fluida em máquinas de 16 GB de RAM).

## Decisão

1. Adotar **DuckDB + `dbt-duckdb`** com extensão `httpfs` lendo e escrevendo diretamente nos buckets S3 do MinIO (`s3_url_style='path'`), dispensando clusters JVM pesados (como Spark) para volumes de gigabytes em nó único.
2. Estruturar a transformação em **Arquitetura Medallion**:
   - **Silver (`staging` / `intermediate`):** Deduplicação CDC idempotente via `QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _cdc_ts_ms DESC, _kafka_offset DESC) = 1`, aplicando `WHERE _cdc_op != 'd'` *após* o particionamento para respeitar *tombstones* de exclusão.
   - **Snapshots (`SCD Tipo 2`):** `snp_clientes_scd2` e `snp_produtos_scd2` gerenciando janelas `valid_from` e `valid_to`.
   - **Gold (`marts` — Kimball Star Schema):** `dim_calendario`, `dim_clientes`, `dim_produtos` (enriquecida com sentimento de reviews do MongoDB), `fato_pedidos`, `fato_itens_pedido` (com *Point-in-Time SCD2 Joins*) e `fato_funil_conversao` (cruzando sessões NoSQL com pedidos SQL).
3. Proteger todas as camadas com **55 contratos automatizados no `dbt test`** (unicidade, não-nulos, valores aceitos e integridade referencial).

## Consequências e Trade-offs

- **Positivas:** Execução vetorizada em segundos com consumo residual de memória; SQL analítico expressivo e 100% testado; atribuição temporal precisa (*Point-in-Time*) sem *fan-out* nas tabelas fato.
- **Negativas / Mitigações:** DuckDB opera em modelo *single-node* e *single-writer* (para escala de múltiplos terabytes distribuídos, o mesmo grafo SQL do `dbt` pode ser portado para `dbt-spark`, `dbt-trino` ou `dbt-snowflake` trocando apenas o adaptador).
