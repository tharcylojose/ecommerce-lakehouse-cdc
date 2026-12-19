# ADR 0001: Polyglot Persistence OLTP Integrado via Log-Based CDC (Debezium + Kafka KRaft)

- **Status:** Aceito
- **Data:** 2026-12

## Contexto

Um e-commerce moderno lida simultaneamente com dois perfis de dados incompatíveis em um único modelo de banco:
1. **Transações financeiras e estoque** (`clientes`, `produtos`, `pedidos`, `itens_pedido`), que exigem garantias estritas ACID, integridade referencial e bloqueio pessimista (`SELECT ... FOR UPDATE`).
2. **Eventos comportamentais de alta frequência e avaliações** (`clickstream_events`, `product_reviews`), cujos atributos variam conforme a categoria do produto ou versão do cliente mobile.

Abordagens ingênuas como *batch polling* periódico sobrecarregam o banco transacional e perdem estados intermediários de `UPDATE`/`DELETE`, enquanto *Dual-Writes* na camada de aplicação (gravar no SQL e publicar no Kafka via código) introduzem inconsistência silenciosa em falhas parciais de rede.

## Decisão

1. Adotar **Polyglot Persistence** na camada OLTP: **PostgreSQL 16** para entidades relacionais e **MongoDB 7 (Replica Set `rs0`)** para documentos semiestruturados, expostos por uma **FastAPI assíncrona** (`SQLAlchemy 2.0 + asyncpg` e `Motor`).
2. Desacoplar totalmente a propagação analítica usando **Log-Based Change Data Capture (Debezium Connect 2.7)**:
   - No PostgreSQL: decodificação lógica nativa (`pgoutput`) com `wal_level=logical` e `REPLICA IDENTITY FULL` (entregando `before` e `after` completos).
   - No MongoDB: leitura de *Change Streams* sobre o *Oplog* (`change_streams_update_full`).
3. Operar o **Apache Kafka 3.8 em modo KRaft** (eliminando o Zookeeper) com *Dual Listeners* (`INTERNAL` e `EXTERNAL`) e registro declarativo idempotente via `PUT /connectors/{name}/config`.

## Consequências e Trade-offs

- **Positivas:** Zero acoplamento da FastAPI com o Kafka; latência sub-segundo na captura de eventos; auditoria completa de estados anteriores (`before`) e exclusões (`DELETE`); economia de ~500 MB de RAM ao eliminar o Zookeeper.
- **Negativas / Mitigações:** O *Replication Slot* do PostgreSQL retém segmentos WAL caso o Debezium fique inativo por longos períodos (mitigado com *healthchecks* automatizados e monitoramento via Redpanda Console). Os conectores SQL e NoSQL emitem envelopes com estruturas distintas em `after` (objeto nativo vs. string BSON), normalizados por `cdc_envelope.py`.
