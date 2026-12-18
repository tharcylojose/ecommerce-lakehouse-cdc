"""Consumidor Micro-Batch CDC -> Data Lake Bronze (Parquet no MinIO) + Pandera DLQ.

Garantias de Engenharia:
- Commit manual síncrono (`enable.auto.commit=False`): o offset no Kafka só avança
  depois que os arquivos Parquet válidos foram persistidos no `s3://bronze` E os
  registros anômalos foram persistidos no `s3://quarantine` + tópico `dlq.cdc.events`.
- Particionamento estilo Hive (`source=.../entity=.../dt=YYYY-MM-DD/part-*.parquet`),
  permitindo partition pruning direto pelo DuckDB + dbt na Fase 4.
"""
import argparse
import json
import os
import time
import uuid
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

import boto3
from botocore.client import Config
from confluent_kafka import Consumer, KafkaError, Producer

from cdc_envelope import parse_debezium_message
from contracts import (
    dataframe_to_parquet_bytes,
    flatten_cdc_record,
    split_valid_and_quarantine,
)

CDC_TOPICS = [
    "cdc.postgres.public.clientes",
    "cdc.postgres.public.produtos",
    "cdc.postgres.public.pedidos",
    "cdc.postgres.public.itens_pedido",
    "cdc.mongo.ecommerce_events.clickstream_events",
    "cdc.mongo.ecommerce_events.product_reviews",
]

DLQ_TOPIC = "dlq.cdc.events"


def build_s3_client() -> Any:
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"),
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )


def gravar_parquet_bronze(
    s3_client: Any,
    source_system: str,
    entity: str,
    parquet_bytes: bytes,
) -> str:
    dt_partition = datetime.now(UTC).strftime("%Y-%m-%d")
    ts_ms = int(time.time() * 1000)
    short_id = uuid.uuid4().hex[:8]
    s3_key = (
        f"source={source_system}/entity={entity}/dt={dt_partition}/"
        f"part-{ts_ms}-{short_id}.parquet"
    )
    s3_client.put_object(
        Bucket="bronze",
        Key=s3_key,
        Body=parquet_bytes,
        ContentType="application/octet-stream",
    )
    return s3_key


def rotear_para_dlq_e_quarentena(
    s3_client: Any,
    dlq_producer: Producer,
    entity: str,
    quarantined_items: list[dict[str, Any]],
) -> str:
    dt_partition = datetime.now(UTC).strftime("%Y-%m-%d")
    ts_ms = int(time.time() * 1000)
    short_id = uuid.uuid4().hex[:8]
    s3_key = f"entity={entity}/dt={dt_partition}/quarantine-{ts_ms}-{short_id}.jsonl"

    lines: list[str] = []
    for item in quarantined_items:
        serialized = json.dumps(item, ensure_ascii=False)
        lines.append(serialized)
        dlq_producer.produce(
            DLQ_TOPIC,
            key=entity.encode("utf-8"),
            value=serialized.encode("utf-8"),
        )

    dlq_producer.flush(timeout=10.0)
    s3_client.put_object(
        Bucket="quarantine",
        Key=s3_key,
        Body=("\n".join(lines) + "\n").encode("utf-8"),
        ContentType="application/x-ndjson",
    )
    return s3_key


def processar_micro_batch(
    raw_messages: list[Any],
    s3_client: Any,
    dlq_producer: Producer,
    stats: dict[str, int],
) -> None:
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    unparseable_dlq: list[dict[str, Any]] = []

    for msg in raw_messages:
        topic = msg.topic()
        partition = msg.partition()
        offset = msg.offset()
        raw_bytes = msg.value()
        if raw_bytes is None:
            continue

        try:
            decoded_json = json.loads(raw_bytes.decode("utf-8"))
            ev = parse_debezium_message(decoded_json)
            flat = flatten_cdc_record(
                source_system=ev.source_system,
                entity=ev.entity,
                operation=ev.operation,
                event_ts_ms=ev.event_ts_ms,
                before=ev.before,
                after=ev.after,
                kafka_topic=topic,
                kafka_partition=partition,
                kafka_offset=offset,
            )
            grouped[(ev.source_system, ev.entity)].append(flat)
        except Exception as exc:
            unparseable_dlq.append(
                {
                    "entity": "corrupted_envelope",
                    "quarantined_at": datetime.now(UTC).isoformat(),
                    "failure_reasons": [{"check": "envelope_parse_error", "error": str(exc)}],
                    "kafka_meta": {"topic": topic, "partition": partition, "offset": offset},
                    "raw_payload": raw_bytes.decode("utf-8", errors="replace"),
                }
            )

    if unparseable_dlq:
        rotear_para_dlq_e_quarentena(s3_client, dlq_producer, "corrupted_envelope", unparseable_dlq)
        stats["quarantined_rows"] += len(unparseable_dlq)

    for (source_system, entity), rows in grouped.items():
        valid_df, quarantined = split_valid_and_quarantine(entity, rows)

        if not valid_df.empty:
            parquet_bytes = dataframe_to_parquet_bytes(entity, valid_df)
            s3_key = gravar_parquet_bronze(s3_client, source_system, entity, parquet_bytes)
            stats["valid_rows"] += len(valid_df)
            stats["parquet_files"] += 1
            print(
                f"[Bronze Sink] Gravado s3://bronze/{s3_key} "
                f"({len(valid_df)} registros válidos | {len(parquet_bytes)} bytes)"
            )

        if quarantined:
            q_key = rotear_para_dlq_e_quarentena(s3_client, dlq_producer, entity, quarantined)
            stats["quarantined_rows"] += len(quarantined)
            print(
                f"[Pandera Gate -> DLQ] {len(quarantined)} registro(s) anômalo(s) de '{entity}' "
                f"isolados em s3://quarantine/{q_key} e tópico '{DLQ_TOPIC}'!"
            )


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingestor Micro-Batch Bronze Lakehouse + DLQ")
    parser.add_argument(
        "--drain",
        action="store_true",
        help="Drena todo o backlog atual do Kafka e encerra após 3 polls ociosos.",
    )
    args = parser.parse_args()

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    group_id = os.getenv("KAFKA_GROUP_ID", "bronze-lakehouse-ingestor-v1")
    batch_max_size = int(os.getenv("BATCH_MAX_SIZE", "150"))
    batch_max_wait = float(os.getenv("BATCH_MAX_WAIT_SEC", "4.0"))

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    dlq_producer = Producer({"bootstrap.servers": bootstrap})
    s3_client = build_s3_client()

    consumer.subscribe(CDC_TOPICS)
    print(
        f"[Bronze Ingestor] Conectado a {bootstrap} (group={group_id}) | "
        f"mode={'drain' if args.drain else 'continuous'} | batch_size={batch_max_size}"
    )

    stats = {"valid_rows": 0, "quarantined_rows": 0, "parquet_files": 0, "batches_committed": 0}
    buffer: list[Any] = []
    batch_started_at = time.monotonic()
    idle_polls = 0

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                idle_polls += 1
            elif msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[Bronze Ingestor] Aviso Kafka: {msg.error()}")
                idle_polls += 1
            else:
                idle_polls = 0
                buffer.append(msg)

            tempo_decorrido = time.monotonic() - batch_started_at
            deve_descarregar = len(buffer) >= batch_max_size or (
                buffer and (tempo_decorrido >= batch_max_wait or (args.drain and idle_polls >= 2))
            )

            if deve_descarregar:
                processar_micro_batch(buffer, s3_client, dlq_producer, stats)
                # Só confirma o offset no Kafka DEPOIS que o S3 e a DLQ persistiram com sucesso!
                consumer.commit(asynchronous=False)
                stats["batches_committed"] += 1
                buffer.clear()
                batch_started_at = time.monotonic()

            if args.drain and not buffer and idle_polls >= 4:
                break
    except KeyboardInterrupt:
        print("\n[Bronze Ingestor] Encerrando graciosamente...")
    finally:
        if buffer:
            processar_micro_batch(buffer, s3_client, dlq_producer, stats)
            consumer.commit(asynchronous=False)
            stats["batches_committed"] += 1
        consumer.close()

    print("\n=== RESUMO DO BRONZE LAKEHOUSE INGESTOR ===")
    for k, v in stats.items():
        print(f"  - {k}: {v}")


if __name__ == "__main__":
    main()
