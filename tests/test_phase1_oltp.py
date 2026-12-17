"""Testes unitários e de integração da Fase 1 (Contratos Pydantic, Modo Caos e API OLTP)."""
import sys
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from pydantic import ValidationError

ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR / "services" / "api"))
sys.path.insert(0, str(ROOT_DIR / "services" / "simulator"))

from app.schemas import (  # noqa: E402
    ClickstreamEventCreate,
    ClienteCreate,
    ProdutoPrecoUpdate,
)
from chaos import CHAOS_SCENARIOS, build_chaos_event  # noqa: E402


def test_contrato_cliente_rejeita_estado_invalido() -> None:
    with pytest.raises(ValidationError):
        ClienteCreate(
            nome="João Silva",
            email="joao@teste.com",
            cpf="123.456.789-00",
            cidade="São Paulo",
            estado="SAO",  # Deve ter exatamente 2 letras (UF)
            segmento="bronze",
        )


def test_contrato_preco_rejeita_valor_negativo_ou_zero() -> None:
    with pytest.raises(ValidationError):
        ProdutoPrecoUpdate(preco_atual=Decimal("-10.00"))

    with pytest.raises(ValidationError):
        ProdutoPrecoUpdate(preco_atual=Decimal("0.00"))


@pytest.mark.parametrize("scenario", CHAOS_SCENARIOS)
def test_eventos_modo_caos_violam_contrato_estrito_de_clickstream(scenario: str) -> None:
    """Garante que os cenários de caos geram anomalias reais que violam o contrato."""
    evento_corrompido = build_chaos_event(scenario)
    assert evento_corrompido["chaos_injected"] is True

    if scenario != "corrupted_timestamp_format":
        # Os 3 primeiros cenários violam diretamente o schema Pydantic de entrada;
        # o 4º corrompe o campo temporal criado_em que será barrado pelo Pandera na Fase 3.
        with pytest.raises(ValidationError):
            ClickstreamEventCreate(**evento_corrompido)
    else:
        assert "INVALID" in evento_corrompido["criado_em"]


def test_integracao_api_oltp_quando_online() -> None:
    """Testa ponta a ponta a API real no Docker caso esteja em execução."""
    try:
        health = httpx.get("http://localhost:8000/health", timeout=2.0)
    except httpx.HTTPError:
        pytest.skip("Container da API não está rodando localmente.")

    assert health.status_code == 200
    body = health.json()
    assert body["status"] == "ok"
    assert body["services"]["postgresql_oltp"] == "healthy"
    assert body["services"]["mongodb_replicaset"] == "healthy"

    produtos = httpx.get("http://localhost:8000/produtos", timeout=3.0)
    assert produtos.status_code == 200
    assert len(produtos.json()) >= 12

    stats = httpx.get("http://localhost:8000/stats/oltp", timeout=3.0)
    assert stats.status_code == 200
    stats_body = stats.json()
    assert stats_body["postgresql"]["produtos"] >= 12
