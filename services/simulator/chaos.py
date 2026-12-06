"""Gerador determinístico/aleatório de anomalias de dados (Modo Caos).

Simula falhas reais de produtores legados (apps mobile desatualizados,
erros de serialização, preços negativos e timestamps inválidos) para
validar a barreira de qualidade (Pandera + DLQ) nas Fases 3 e 6.
"""
import random
import uuid
from typing import Any

CHAOS_SCENARIOS = (
    "missing_required_fields",
    "negative_price_anomaly",
    "invalid_event_type_enum",
    "corrupted_timestamp_format",
)


def build_chaos_event(scenario: str | None = None) -> dict[str, Any]:
    chosen = scenario or random.choice(CHAOS_SCENARIOS)

    if chosen == "missing_required_fields":
        return {
            "session_id": None,
            "cliente_id": None,
            "event_type": None,
            "produto_sku": "ELE-NB-001",
            "chaos_injected": True,
            "chaos_reason": chosen,
        }

    if chosen == "negative_price_anomaly":
        return {
            "session_id": f"sess-chaos-{uuid.uuid4().hex[:10]}",
            "cliente_id": str(uuid.uuid4()),
            "event_type": "product_view",
            "produto_sku": "ELE-SM-004",
            "preco_visualizado": -949.99,
            "device": "mobile_android",
            "chaos_injected": True,
            "chaos_reason": chosen,
        }

    if chosen == "invalid_event_type_enum":
        return {
            "session_id": f"sess-chaos-{uuid.uuid4().hex[:10]}",
            "cliente_id": str(uuid.uuid4()),
            "event_type": "UNKNOWN_CORRUPTED_EVENT_V0",
            "produto_sku": "CAS-CF-005",
            "preco_visualizado": 849.90,
            "device": "legacy_webview",
            "chaos_injected": True,
            "chaos_reason": chosen,
        }

    return {
        "session_id": f"sess-chaos-{uuid.uuid4().hex[:10]}",
        "cliente_id": str(uuid.uuid4()),
        "event_type": "add_to_cart",
        "produto_sku": "ESP-TN-008",
        "preco_visualizado": 799.90,
        "criado_em": "2099-99-99T99:99:99Z_INVALID",
        "chaos_injected": True,
        "chaos_reason": "corrupted_timestamp_format",
    }
