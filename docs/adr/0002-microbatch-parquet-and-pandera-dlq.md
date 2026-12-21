# ADR 0002: Ingestão Micro-Batch em Parquet (Snappy) com Poison-Pill Isolation (Pandera + DLQ)

- **Status:** Aceito
- **Data:** 2026-12

## Contexto

Fontes NoSQL *schemaless* (como webhooks legados gravando no MongoDB) inevitavelmente introduzem anomalias de dados (campos obrigatórios nulos, preços negativos, tipos corrompidos). Em pipelines de streaming para Object Storage (S3/MinIO), dois anti-padrões comuns comprometem a operação:
1. Gravar um arquivo no S3 por mensagem individual do Kafka (*Small Files Problem*), degradando severamente leituras analíticas.
2. Interromper o consumidor inteiro quando uma mensagem inválida aparece no lote (*Poison Pill*) ou usar *auto-commit* de *offset* perdendo dados em falhas de upload.

## Decisão

1. Construir o consumidor `bronze-ingestor` operando em **micro-batches** configuráveis (tamanho ou janela temporal) com **`enable.auto.commit=False`**, executando `consumer.commit(asynchronous=False)` somente após confirmação de persistência no Object Storage e na DLQ (*At-Least-Once Delivery*).
2. Padronizar a camada Bronze em **Apache Parquet com compressão Snappy**, schemas colunares explícitos via **PyArrow** (`ARROW_SCHEMAS`, evitando inferência de tipo `null` em lotes pequenos) e **Particionamento Hive** (`source=.../entity=.../dt=YYYY-MM-DD/`).
3. Aplicar **Data Quality Gate vetorial em nível de linha com Pandera (`lazy=True`)**: registros válidos seguem normalmente para `s3://bronze`, enquanto apenas os índices reprovados são isolados e roteados simultaneamente para `s3://quarantine` (JSONL forense) e para o tópico Kafka `dlq.cdc.events`.

## Consequências e Trade-offs

- **Positivas:** Alta taxa de compressão e *predicate/partition pruning* nativo; resiliência total contra dados corrompidos sem paralisar a ingestão; rastreabilidade forense da coluna e regra violada.
- **Negativas / Mitigações:** Garantia *At-Least-Once* significa que uma queda abrupta exatamente entre o upload S3 e o commit Kafka reprocessará o último micro-lote (mitigado de forma determinística pela deduplicação `QUALIFY ROW_NUMBER()` na camada Silver).
