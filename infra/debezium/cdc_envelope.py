"""Utilitário para decodificar e normalizar envelopes CDC do Debezium (PostgreSQL & MongoDB).

Diferença fundamental tratada aqui:
- No conector PostgreSQL (`pgoutput`), `before` e `after` já vêm como dicionários JSON nativos.
- No conector MongoDB (`change_streams`), `after` vem serializado como uma STRING JSON contendo
  Extended JSON do BSON (ex: `{"_id": {"$oid": "..."}}`), exigindo um segundo `json.loads`.
"""
import json
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class NormalizedCdcEvent:
    source_system: str  # "postgresql" | "mongodb"
    entity: str         # nome da tabela ou coleção
    operation: str      # "c" (create), "u" (update), "d" (delete), "r" (read/snapshot)
    event_ts_ms: int
    before: dict[str, Any] | None
    after: dict[str, Any] | None


def _decode_field(raw_val: Any) -> dict[str, Any] | None:
    if raw_val is None:
        return None
    if isinstance(raw_val, dict):
        return raw_val
    if isinstance(raw_val, str):
        parsed = json.loads(raw_val)
        if isinstance(parsed, dict):
            # Simplifica _id do Mongo Extended JSON se presente
            if isinstance(parsed.get("_id"), dict) and "$oid" in parsed["_id"]:
                parsed["_id"] = parsed["_id"]["$oid"]
            return parsed
    raise ValueError(f"Formato inesperado em campo before/after do CDC: {type(raw_val)}")


def parse_debezium_message(message: dict[str, Any]) -> NormalizedCdcEvent:
    # Suporta tanto mensagens com schemas.enable=false quanto envelope {"payload": ...}
    payload = message.get("payload", message)

    source = payload.get("source", {})
    connector = source.get("connector", "")
    op = payload.get("op")
    ts_ms = int(payload.get("ts_ms") or source.get("ts_ms") or 0)

    if not op:
        raise ValueError("Mensagem não possui campo de operação CDC ('op').")

    if connector == "postgresql":
        entity = source.get("table", "unknown")
        source_system = "postgresql"
    elif connector == "mongodb":
        entity = source.get("collection", "unknown")
        source_system = "mongodb"
    else:
        entity = source.get("table") or source.get("collection") or "unknown"
        source_system = connector or "unknown"

    return NormalizedCdcEvent(
        source_system=source_system,
        entity=entity,
        operation=op,
        event_ts_ms=ts_ms,
        before=_decode_field(payload.get("before")),
        after=_decode_field(payload.get("after")),
    )
