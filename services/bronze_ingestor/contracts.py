"""Contratos de Qualidade de Dados (Pandera) e Schemas Colunares (PyArrow Parquet).

Responsabilidades deste módulo:
1. Achatar (flatten) o envelope CDC normalizado preservando metadados de auditoria
   (_cdc_op, _cdc_ts_ms, _kafka_offset, _before_json) junto às colunas de negócio.
2. Validar micro-batches em nível de linha (lazy=True) com Pandera:
   - Linhas íntegras seguem para gravação Parquet (Snappy) no bucket `bronze`.
   - Linhas anômalas (ex: Modo Caos do MongoDB) são isoladas individualmente sem
     derrubar o lote inteiro (poison-pill isolation) e enviadas para `quarantine` + `DLQ`.
"""
import json
from datetime import UTC, datetime
from typing import Any

import pandas as pd
import pyarrow as pa_arrow

try:
    import pandera.pandas as pa
except ImportError:  # pragma: no cover
    import pandera as pa  # type: ignore[no-redef]

VALID_CLICKSTREAM_EVENTS = [
    "page_view",
    "product_view",
    "search",
    "add_to_cart",
    "remove_from_cart",
    "checkout_start",
    "purchase_completed",
]

VALID_CDC_OPS = ["c", "u", "d", "r"]

# Metadados padrão anexados a todas as tabelas Bronze
CDC_META_FIELDS = [
    pa_arrow.field("_cdc_op", pa_arrow.string()),
    pa_arrow.field("_cdc_ts_ms", pa_arrow.int64()),
    pa_arrow.field("_ingested_at", pa_arrow.string()),
    pa_arrow.field("_kafka_topic", pa_arrow.string()),
    pa_arrow.field("_kafka_partition", pa_arrow.int32()),
    pa_arrow.field("_kafka_offset", pa_arrow.int64()),
    pa_arrow.field("_before_json", pa_arrow.string()),
]

# Schemas PyArrow explícitos evitam colunas do tipo 'null' em micro-batches pequenos
ARROW_SCHEMAS: dict[str, pa_arrow.Schema] = {
    "clientes": pa_arrow.schema(
        [
            pa_arrow.field("id", pa_arrow.string()),
            pa_arrow.field("nome", pa_arrow.string()),
            pa_arrow.field("email", pa_arrow.string()),
            pa_arrow.field("cpf", pa_arrow.string()),
            pa_arrow.field("cidade", pa_arrow.string()),
            pa_arrow.field("estado", pa_arrow.string()),
            pa_arrow.field("segmento", pa_arrow.string()),
            pa_arrow.field("criado_em", pa_arrow.string()),
            pa_arrow.field("atualizado_em", pa_arrow.string()),
            *CDC_META_FIELDS,
        ]
    ),
    "produtos": pa_arrow.schema(
        [
            pa_arrow.field("id", pa_arrow.string()),
            pa_arrow.field("sku", pa_arrow.string()),
            pa_arrow.field("nome", pa_arrow.string()),
            pa_arrow.field("categoria", pa_arrow.string()),
            pa_arrow.field("marca", pa_arrow.string()),
            pa_arrow.field("preco_atual", pa_arrow.float64()),
            pa_arrow.field("custo", pa_arrow.float64()),
            pa_arrow.field("estoque", pa_arrow.int64()),
            pa_arrow.field("ativo", pa_arrow.bool_()),
            pa_arrow.field("criado_em", pa_arrow.string()),
            pa_arrow.field("atualizado_em", pa_arrow.string()),
            *CDC_META_FIELDS,
        ]
    ),
    "pedidos": pa_arrow.schema(
        [
            pa_arrow.field("id", pa_arrow.string()),
            pa_arrow.field("cliente_id", pa_arrow.string()),
            pa_arrow.field("status", pa_arrow.string()),
            pa_arrow.field("metodo_pagamento", pa_arrow.string()),
            pa_arrow.field("valor_frete", pa_arrow.float64()),
            pa_arrow.field("valor_desconto", pa_arrow.float64()),
            pa_arrow.field("valor_total", pa_arrow.float64()),
            pa_arrow.field("endereco_entrega_cidade", pa_arrow.string()),
            pa_arrow.field("endereco_entrega_estado", pa_arrow.string()),
            pa_arrow.field("criado_em", pa_arrow.string()),
            pa_arrow.field("atualizado_em", pa_arrow.string()),
            *CDC_META_FIELDS,
        ]
    ),
    "itens_pedido": pa_arrow.schema(
        [
            pa_arrow.field("id", pa_arrow.string()),
            pa_arrow.field("pedido_id", pa_arrow.string()),
            pa_arrow.field("produto_id", pa_arrow.string()),
            pa_arrow.field("quantidade", pa_arrow.int64()),
            pa_arrow.field("preco_unitario", pa_arrow.float64()),
            pa_arrow.field("subtotal", pa_arrow.float64()),
            pa_arrow.field("criado_em", pa_arrow.string()),
            *CDC_META_FIELDS,
        ]
    ),
    "clickstream_events": pa_arrow.schema(
        [
            pa_arrow.field("_id", pa_arrow.string()),
            pa_arrow.field("session_id", pa_arrow.string()),
            pa_arrow.field("cliente_id", pa_arrow.string()),
            pa_arrow.field("event_type", pa_arrow.string()),
            pa_arrow.field("produto_sku", pa_arrow.string()),
            pa_arrow.field("categoria", pa_arrow.string()),
            pa_arrow.field("preco_visualizado", pa_arrow.float64()),
            pa_arrow.field("device", pa_arrow.string()),
            pa_arrow.field("utm_source", pa_arrow.string()),
            pa_arrow.field("source_channel", pa_arrow.string()),
            pa_arrow.field("metadata_json", pa_arrow.string()),
            pa_arrow.field("criado_em", pa_arrow.string()),
            *CDC_META_FIELDS,
        ]
    ),
    "product_reviews": pa_arrow.schema(
        [
            pa_arrow.field("_id", pa_arrow.string()),
            pa_arrow.field("produto_sku", pa_arrow.string()),
            pa_arrow.field("cliente_id", pa_arrow.string()),
            pa_arrow.field("nota", pa_arrow.int64()),
            pa_arrow.field("titulo", pa_arrow.string()),
            pa_arrow.field("comentario", pa_arrow.string()),
            pa_arrow.field("atributos_categoria_json", pa_arrow.string()),
            pa_arrow.field("tags_json", pa_arrow.string()),
            pa_arrow.field("criado_em", pa_arrow.string()),
            *CDC_META_FIELDS,
        ]
    ),
}


def _check_valid_iso_timestamp(series: pd.Series) -> pd.Series:
    parsed = pd.to_datetime(series, errors="coerce", utc=True)
    return parsed.notna()


iso_ts_check = pa.Check(
    _check_valid_iso_timestamp,
    name="valid_iso8601_timestamp",
    error="Timestamp não está em formato ISO-8601 válido.",
)

PANDERA_CONTRACTS: dict[str, pa.DataFrameSchema] = {
    "clientes": pa.DataFrameSchema(
        {
            "id": pa.Column(str, nullable=False, checks=pa.Check.str_length(min_value=8)),
            "email": pa.Column(str, nullable=False, checks=pa.Check.str_contains("@")),
            "estado": pa.Column(str, nullable=False, checks=pa.Check.str_length(2, 2)),
            "segmento": pa.Column(
                str, nullable=False, checks=pa.Check.isin(["bronze", "silver", "gold", "vip"])
            ),
            "_cdc_op": pa.Column(str, nullable=False, checks=pa.Check.isin(VALID_CDC_OPS)),
        },
        strict=False,
    ),
    "produtos": pa.DataFrameSchema(
        {
            "id": pa.Column(str, nullable=False),
            "sku": pa.Column(str, nullable=False, checks=pa.Check.str_length(min_value=3)),
            "preco_atual": pa.Column(float, nullable=False, coerce=True, checks=pa.Check.gt(0)),
            "custo": pa.Column(float, nullable=False, coerce=True, checks=pa.Check.ge(0)),
            "_cdc_op": pa.Column(str, nullable=False, checks=pa.Check.isin(VALID_CDC_OPS)),
        },
        strict=False,
    ),
    "pedidos": pa.DataFrameSchema(
        {
            "id": pa.Column(str, nullable=False),
            "cliente_id": pa.Column(str, nullable=False),
            "valor_total": pa.Column(float, nullable=False, coerce=True, checks=pa.Check.gt(0)),
            "_cdc_op": pa.Column(str, nullable=False, checks=pa.Check.isin(VALID_CDC_OPS)),
        },
        strict=False,
    ),
    "itens_pedido": pa.DataFrameSchema(
        {
            "id": pa.Column(str, nullable=False),
            "pedido_id": pa.Column(str, nullable=False),
            "produto_id": pa.Column(str, nullable=False),
            "quantidade": pa.Column(int, nullable=False, coerce=True, checks=pa.Check.gt(0)),
            "subtotal": pa.Column(float, nullable=False, coerce=True, checks=pa.Check.gt(0)),
            "_cdc_op": pa.Column(str, nullable=False, checks=pa.Check.isin(VALID_CDC_OPS)),
        },
        strict=False,
    ),
    "clickstream_events": pa.DataFrameSchema(
        {
            "_id": pa.Column(str, nullable=False),
            "session_id": pa.Column(str, nullable=False, checks=pa.Check.str_length(min_value=6)),
            "event_type": pa.Column(
                str, nullable=False, checks=pa.Check.isin(VALID_CLICKSTREAM_EVENTS)
            ),
            "preco_visualizado": pa.Column(
                float, nullable=True, coerce=True, checks=pa.Check.gt(0)
            ),
            "criado_em": pa.Column(str, nullable=False, checks=iso_ts_check),
            "_cdc_op": pa.Column(str, nullable=False, checks=pa.Check.isin(VALID_CDC_OPS)),
        },
        strict=False,
    ),
    "product_reviews": pa.DataFrameSchema(
        {
            "_id": pa.Column(str, nullable=False),
            "produto_sku": pa.Column(str, nullable=False),
            "cliente_id": pa.Column(str, nullable=False),
            "nota": pa.Column(int, nullable=False, coerce=True, checks=pa.Check.in_range(1, 5)),
            "criado_em": pa.Column(str, nullable=False, checks=iso_ts_check),
            "_cdc_op": pa.Column(str, nullable=False, checks=pa.Check.isin(VALID_CDC_OPS)),
        },
        strict=False,
    ),
}


def _to_json_str(val: Any) -> str | None:
    if val is None:
        return None
    return json.dumps(val, ensure_ascii=False)


def flatten_cdc_record(
    source_system: str,
    entity: str,
    operation: str,
    event_ts_ms: int,
    before: dict[str, Any] | None,
    after: dict[str, Any] | None,
    kafka_topic: str,
    kafka_partition: int,
    kafka_offset: int,
) -> dict[str, Any]:
    """Combina atributos de negócio (de `after`, ou `before` em DELETEs) + metadados CDC."""
    base = after if after is not None else (before or {})
    ingested_now = datetime.now(UTC).isoformat()

    meta = {
        "_cdc_op": operation,
        "_cdc_ts_ms": int(event_ts_ms),
        "_ingested_at": ingested_now,
        "_kafka_topic": kafka_topic,
        "_kafka_partition": int(kafka_partition),
        "_kafka_offset": int(kafka_offset),
        "_before_json": _to_json_str(before),
    }

    if entity == "clickstream_events":
        return {
            "_id": str(base.get("_id")) if base.get("_id") is not None else None,
            "session_id": base.get("session_id"),
            "cliente_id": base.get("cliente_id"),
            "event_type": base.get("event_type"),
            "produto_sku": base.get("produto_sku"),
            "categoria": base.get("categoria"),
            "preco_visualizado": (
                float(base["preco_visualizado"])
                if base.get("preco_visualizado") is not None
                else None
            ),
            "device": base.get("device"),
            "utm_source": base.get("utm_source"),
            "source_channel": base.get("source_channel", "api_validated"),
            "metadata_json": _to_json_str(base.get("metadata")),
            "criado_em": str(base["criado_em"]) if base.get("criado_em") is not None else None,
            **meta,
        }

    if entity == "product_reviews":
        return {
            "_id": str(base.get("_id")) if base.get("_id") is not None else None,
            "produto_sku": base.get("produto_sku"),
            "cliente_id": base.get("cliente_id"),
            "nota": int(base["nota"]) if base.get("nota") is not None else None,
            "titulo": base.get("titulo"),
            "comentario": base.get("comentario"),
            "atributos_categoria_json": _to_json_str(base.get("atributos_categoria")),
            "tags_json": _to_json_str(base.get("tags")),
            "criado_em": str(base["criado_em"]) if base.get("criado_em") is not None else None,
            **meta,
        }

    schema = ARROW_SCHEMAS.get(entity)
    if schema is None:
        raise ValueError(f"Entidade desconhecida sem schema Bronze registrado: {entity}")

    row: dict[str, Any] = {}
    for field in schema:
        if field.name in meta:
            row[field.name] = meta[field.name]
            continue
        raw_v = base.get(field.name)
        if raw_v is None:
            row[field.name] = None
        elif pa_arrow.types.is_floating(field.type):
            row[field.name] = float(raw_v)
        elif pa_arrow.types.is_integer(field.type):
            row[field.name] = int(raw_v)
        elif pa_arrow.types.is_boolean(field.type):
            row[field.name] = bool(raw_v)
        else:
            row[field.name] = str(raw_v)

    return row


def split_valid_and_quarantine(
    entity: str,
    rows: list[dict[str, Any]],
) -> tuple[pd.DataFrame, list[dict[str, Any]]]:
    """Aplica contrato Pandera em lote e separa linhas válidas das linhas em quarentena."""
    if not rows:
        return pd.DataFrame(), []

    contract = PANDERA_CONTRACTS.get(entity)
    if contract is None:
        raise ValueError(f"Contrato Pandera não definido para entidade: {entity}")

    df = pd.DataFrame(rows)

    # Registros de DELETE lógico (_cdc_op == 'd') carregam apenas o tombstone e passam direto
    mask_delete = df["_cdc_op"] == "d"
    df_deletes = df[mask_delete]
    df_active = df[~mask_delete]

    if df_active.empty:
        return df_deletes.reset_index(drop=True), []

    try:
        contract.validate(df_active, lazy=True)
        valid_df = pd.concat([df_active, df_deletes], ignore_index=True)
        return valid_df, []
    except pa.errors.SchemaErrors as exc:
        failures_df = exc.failure_cases
        bad_indices: dict[int, list[dict[str, Any]]] = {}

        for _, fail_row in failures_df.iterrows():
            idx = fail_row.get("index")
            if pd.isna(idx):
                # Se uma coluna inteira falhou sem índice específico, marca todas as linhas ativas
                for active_idx in df_active.index:
                    bad_indices.setdefault(int(active_idx), []).append(
                        {
                            "column": str(fail_row.get("column")),
                            "check": str(fail_row.get("check")),
                            "failure_case": str(fail_row.get("failure_case")),
                        }
                    )
            else:
                bad_indices.setdefault(int(idx), []).append(
                    {
                        "column": str(fail_row.get("column")),
                        "check": str(fail_row.get("check")),
                        "failure_case": str(fail_row.get("failure_case")),
                    }
                )

        quarantined_records: list[dict[str, Any]] = []
        for bad_idx, reasons in sorted(bad_indices.items()):
            original_row = rows[bad_idx]
            quarantined_records.append(
                {
                    "entity": entity,
                    "quarantined_at": datetime.now(UTC).isoformat(),
                    "failure_reasons": reasons,
                    "raw_record": original_row,
                }
            )

        good_active = df_active.drop(index=list(bad_indices.keys()))
        valid_df = pd.concat([good_active, df_deletes], ignore_index=True)
        return valid_df, quarantined_records


def dataframe_to_parquet_bytes(entity: str, df: pd.DataFrame) -> bytes:
    """Converte DataFrame validado em bytes Parquet com compressão colunar Snappy."""
    schema = ARROW_SCHEMAS[entity]
    # Garante ordem e existência de todas as colunas do schema PyArrow
    aligned = df.reindex(columns=schema.names)
    arrow_table = pa_arrow.Table.from_pandas(aligned, schema=schema, preserve_index=False)

    buf = pa_arrow.BufferOutputStream()
    import pyarrow.parquet as pq

    pq.write_table(arrow_table, buf, compression="snappy")
    return buf.getvalue().to_pybytes()
