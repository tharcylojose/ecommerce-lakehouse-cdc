"""Testes unitários e de integração em tempo real da Fase 2 (Kafka KRaft + Debezium CDC)."""
import json
import sys
import time
import uuid
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
DEBEZIUM_DIR = ROOT_DIR / "infra" / "debezium"
sys.path.insert(0, str(DEBEZIUM_DIR))

from cdc_envelope import parse_debezium_message  # noqa: E402
from register_connectors import CONNECTOR_FILES, carregar_definicao  # noqa: E402


def test_definicoes_conectores_possuem_boas_praticas_cdc() -> None:
    """Garante configurações críticas de produção nos JSONs dos conectores."""
    definicoes = dict(carregar_definicao(DEBEZIUM_DIR / arq) for arq in CONNECTOR_FILES)

    pg_cfg = definicoes["postgres-oltp-connector"]
    assert pg_cfg["plugin.name"] == "pgoutput"
    assert pg_cfg["publication.name"] == "dbz_ecommerce_pub"
    assert pg_cfg["decimal.handling.mode"] == "double"
    assert pg_cfg["value.converter.schemas.enable"] == "false"

    mongo_cfg = definicoes["mongo-oltp-connector"]
    assert mongo_cfg["capture.mode"] == "change_streams_update_full"
    assert mongo_cfg["value.converter.schemas.enable"] == "false"


def test_parser_decodifica_update_postgres_com_before_e_after() -> None:
    envelope_pg = {
        "before": {"id": "abc-123", "sku": "ELE-NB-001", "preco_atual": 4299.90},
        "after": {"id": "abc-123", "sku": "ELE-NB-001", "preco_atual": 3999.90},
        "source": {"connector": "postgresql", "table": "produtos", "ts_ms": 1730000000000},
        "op": "u",
        "ts_ms": 1730000000123,
    }
    parsed = parse_debezium_message(envelope_pg)
    assert parsed.source_system == "postgresql"
    assert parsed.entity == "produtos"
    assert parsed.operation == "u"
    assert parsed.before is not None and parsed.before["preco_atual"] == 4299.90
    assert parsed.after is not None and parsed.after["preco_atual"] == 3999.90


def test_parser_decodifica_string_bson_do_conector_mongodb() -> None:
    envelope_mongo = {
        "before": None,
        "after": json.dumps(
            {
                "_id": {"$oid": "6745abc1234567890abcdef1"},
                "session_id": "sess-999",
                "event_type": "page_view",
            }
        ),
        "source": {"connector": "mongodb", "collection": "clickstream_events"},
        "op": "c",
        "ts_ms": 1730000000999,
    }
    parsed = parse_debezium_message(envelope_mongo)
    assert parsed.source_system == "mongodb"
    assert parsed.entity == "clickstream_events"
    assert parsed.operation == "c"
    assert parsed.after is not None
    assert parsed.after["_id"] == "6745abc1234567890abcdef1"
    assert parsed.after["session_id"] == "sess-999"


def test_integracao_cdc_tempo_real_postgres_e_mongo() -> None:
    """Prova fim-a-fim: mutação na FastAPI -> WAL/Oplog -> Debezium -> Tópico Kafka."""
    confluent_kafka = pytest.importorskip("confluent_kafka")

    try:
        connect_resp = httpx.get("http://localhost:8083/connectors", timeout=2.5)
        api_health = httpx.get("http://localhost:8000/health", timeout=2.5)
    except httpx.HTTPError:
        pytest.skip("Stack CDC (Kafka Connect / API) não está rodando localmente.")

    assert connect_resp.status_code == 200
    assert api_health.status_code == 200
    conectores = connect_resp.json()
    assert "postgres-oltp-connector" in conectores
    assert "mongo-oltp-connector" in conectores

    # 1. Posiciona o consumer exatamente no high-watermark atual antes de disparar mutações
    group_id = f"pytest-cdc-verifier-{uuid.uuid4().hex[:8]}"
    consumer = confluent_kafka.Consumer(
        {
            "bootstrap.servers": "localhost:9092",
            "group.id": group_id,
            "enable.auto.commit": False,
        }
    )
    topicos_alvo = [
        "cdc.postgres.public.produtos",
        "cdc.mongo.ecommerce_events.clickstream_events",
    ]
    particoes_fim = []
    for nome_topico in topicos_alvo:
        _, high_offset = consumer.get_watermark_offsets(
            confluent_kafka.TopicPartition(nome_topico, 0),
            timeout=5.0,
        )
        particoes_fim.append(confluent_kafka.TopicPartition(nome_topico, 0, high_offset))
    consumer.assign(particoes_fim)

    try:
        # 2. Dispara UPDATE real de preço no PostgreSQL via FastAPI
        produtos = httpx.get("http://localhost:8000/produtos", timeout=5.0).json()
        alvo = produtos[0]
        preco_antigo = Decimal(str(alvo["preco_atual"]))
        novo_preco = (preco_antigo + Decimal("1.25")).quantize(Decimal("0.01"))

        patch_resp = httpx.patch(
            f"http://localhost:8000/produtos/{alvo['id']}/preco",
            json={"preco_atual": str(novo_preco), "reposicao_estoque": 1},
            timeout=5.0,
        )
        assert patch_resp.status_code == 200

        # 3. Dispara INSERT real no MongoDB via FastAPI
        marcador_sessao = f"sess-cdc-test-{uuid.uuid4().hex[:10]}"
        click_resp = httpx.post(
            "http://localhost:8000/eventos/clickstream",
            json={
                "session_id": marcador_sessao,
                "event_type": "product_view",
                "produto_sku": alvo["sku"],
                "categoria": alvo["categoria"],
                "preco_visualizado": float(novo_preco),
            },
            timeout=5.0,
        )
        assert click_resp.status_code == 201

        # 4. Consome mensagens do Kafka até encontrar ambos os eventos CDC
        achou_update_pg = False
        achou_insert_mongo = False
        prazo = time.time() + 20.0

        while time.time() < prazo and not (achou_update_pg and achou_insert_mongo):
            msg = consumer.poll(timeout=1.0)
            if msg is None or msg.error() or msg.value() is None:
                continue

            raw_json = json.loads(msg.value().decode("utf-8"))
            ev = parse_debezium_message(raw_json)

            if (
                ev.source_system == "postgresql"
                and ev.entity == "produtos"
                and ev.operation == "u"
                and ev.after is not None
                and ev.after.get("id") == alvo["id"]
                and abs(float(ev.after["preco_atual"]) - float(novo_preco)) < 0.01
            ):
                # REPLICA IDENTITY FULL garante que before também veio preenchido!
                assert ev.before is not None
                assert abs(float(ev.before["preco_atual"]) - float(preco_antigo)) < 0.01
                achou_update_pg = True

            if (
                ev.source_system == "mongodb"
                and ev.entity == "clickstream_events"
                and ev.after is not None
                and ev.after.get("session_id") == marcador_sessao
            ):
                achou_insert_mongo = True

        assert achou_update_pg, "Evento CDC de UPDATE do PostgreSQL não chegou ao Kafka!"
        assert achou_insert_mongo, "Evento CDC de INSERT do MongoDB não chegou ao Kafka!"
    finally:
        consumer.close()
