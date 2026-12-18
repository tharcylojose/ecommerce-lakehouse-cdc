"""Testes unitários e de integração da Fase 3 (Bronze Parquet no MinIO + Pandera Gate + DLQ)."""
import io
import json
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from botocore.exceptions import BotoCoreError, ClientError

ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR / "services" / "bronze_ingestor"))
sys.path.insert(0, str(ROOT_DIR / "services" / "simulator"))
sys.path.insert(0, str(ROOT_DIR / "infra" / "minio"))

from chaos import CHAOS_SCENARIOS, build_chaos_event  # noqa: E402
from contracts import (  # noqa: E402
    ARROW_SCHEMAS,
    dataframe_to_parquet_bytes,
    flatten_cdc_record,
    split_valid_and_quarantine,
)
from init_buckets import LAKEHOUSE_BUCKETS, create_s3_client  # noqa: E402


def _make_valid_clickstream_doc(idx: int) -> dict:
    return {
        "_id": f"67500000000000000000000{idx}",
        "session_id": f"sess-valid-00{idx}",
        "cliente_id": str(uuid.uuid4()),
        "event_type": "product_view",
        "produto_sku": "ELE-NB-001",
        "categoria": "Informática",
        "preco_visualizado": 4299.90,
        "device": "desktop_web",
        "utm_source": "direct",
        "criado_em": datetime.now(UTC).isoformat(),
    }


def test_pandera_isola_os_4_cenarios_de_caos_sem_contaminar_linhas_validas() -> None:
    """Garante Poison-Pill Isolation: 3 linhas boas passam e 4 linhas de caos vão para DLQ."""
    lote: list[dict] = []

    for i in range(1, 4):
        lote.append(
            flatten_cdc_record(
                source_system="mongodb",
                entity="clickstream_events",
                operation="c",
                event_ts_ms=1735000000000 + i,
                before=None,
                after=_make_valid_clickstream_doc(i),
                kafka_topic="cdc.mongo.ecommerce_events.clickstream_events",
                kafka_partition=0,
                kafka_offset=i,
            )
        )

    for offset_idx, scenario in enumerate(CHAOS_SCENARIOS, start=10):
        doc_caos = build_chaos_event(scenario)
        doc_caos["_id"] = f"chaos-id-{offset_idx}"
        doc_caos.setdefault("criado_em", datetime.now(UTC).isoformat())
        lote.append(
            flatten_cdc_record(
                source_system="mongodb",
                entity="clickstream_events",
                operation="c",
                event_ts_ms=1735000000000 + offset_idx,
                before=None,
                after=doc_caos,
                kafka_topic="cdc.mongo.ecommerce_events.clickstream_events",
                kafka_partition=0,
                kafka_offset=offset_idx,
            )
        )

    valid_df, quarantined = split_valid_and_quarantine("clickstream_events", lote)

    assert len(valid_df) == 3
    assert len(quarantined) == 4
    ids_quarentena = {item["raw_record"]["_id"] for item in quarantined}
    assert ids_quarentena == {"chaos-id-10", "chaos-id-11", "chaos-id-12", "chaos-id-13"}
    assert all(len(item["failure_reasons"]) >= 1 for item in quarantined)


def test_tombstone_delete_preserva_chave_primaria_do_before() -> None:
    """Em operações DELETE (_cdc_op='d'), `after` é None; `id` deve vir do `before`."""
    deleted_row = flatten_cdc_record(
        source_system="postgresql",
        entity="produtos",
        operation="d",
        event_ts_ms=1735000099999,
        before={
            "id": "prod-uuid-del-1",
            "sku": "ELE-NB-001",
            "preco_atual": 4299.90,
            "custo": 3100.0,
        },
        after=None,
        kafka_topic="cdc.postgres.public.produtos",
        kafka_partition=0,
        kafka_offset=99,
    )
    valid_df, quarantined = split_valid_and_quarantine("produtos", [deleted_row])
    assert len(quarantined) == 0
    assert len(valid_df) == 1
    assert valid_df.iloc[0]["id"] == "prod-uuid-del-1"
    assert valid_df.iloc[0]["_cdc_op"] == "d"


def test_serializacao_parquet_snappy_respeita_schema_pyarrow() -> None:
    linha = flatten_cdc_record(
        source_system="mongodb",
        entity="clickstream_events",
        operation="c",
        event_ts_ms=1735000000111,
        before=None,
        after=_make_valid_clickstream_doc(1),
        kafka_topic="cdc.mongo.ecommerce_events.clickstream_events",
        kafka_partition=0,
        kafka_offset=1,
    )
    valid_df, quarantined = split_valid_and_quarantine("clickstream_events", [linha])
    assert not quarantined

    parquet_bytes = dataframe_to_parquet_bytes("clickstream_events", valid_df)
    lido = pq.read_table(io.BytesIO(parquet_bytes))

    assert lido.num_rows == 1
    assert lido.schema.equals(ARROW_SCHEMAS["clickstream_events"])
    assert lido.column("session_id").to_pylist() == ["sess-valid-001"]


def test_integracao_bronze_minio_parquet_e_quarentena_dlq() -> None:
    """Valida ao vivo os buckets S3 no MinIO, arquivos Parquet na Bronze e JSONL na Quarentena."""
    s3 = create_s3_client("http://localhost:9000")
    try:
        resp_buckets = s3.list_buckets()
    except (BotoCoreError, ClientError):
        pytest.skip("MinIO local não está acessível em localhost:9000.")

    nomes_buckets = {b["Name"] for b in resp_buckets.get("Buckets", [])}
    for esperado in LAKEHOUSE_BUCKETS:
        assert esperado in nomes_buckets, f"Bucket '{esperado}' não encontrado no MinIO!"

    # Verifica que há arquivos Parquet gravados no bucket bronze e lê um arquivo real
    bronze_objs = s3.list_objects_v2(Bucket="bronze").get("Contents", [])
    parquet_keys = [obj["Key"] for obj in bronze_objs if obj["Key"].endswith(".parquet")]
    assert len(parquet_keys) >= 4, "Esperava arquivos Parquet de múltiplas entidades na Bronze!"

    amostra_key = parquet_keys[0]
    raw_parquet = s3.get_object(Bucket="bronze", Key=amostra_key)["Body"].read()
    tabela = pq.read_table(io.BytesIO(raw_parquet))
    assert tabela.num_rows >= 1
    assert "_cdc_op" in tabela.column_names
    assert "_cdc_ts_ms" in tabela.column_names

    # Verifica que eventos do Modo Caos foram isolados no bucket quarantine
    quarantine_objs = s3.list_objects_v2(Bucket="quarantine").get("Contents", [])
    jsonl_keys = [obj["Key"] for obj in quarantine_objs if obj["Key"].endswith(".jsonl")]
    assert len(jsonl_keys) >= 1, "Esperava registros de Caos bloqueados no bucket quarantine!"

    raw_jsonl = s3.get_object(Bucket="quarantine", Key=jsonl_keys[0])["Body"].read().decode("utf-8")
    primeiro_erro = json.loads(raw_jsonl.strip().splitlines()[0])
    assert "failure_reasons" in primeiro_erro
    assert "raw_record" in primeiro_erro
