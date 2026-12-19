"""Testes unitários e de integração da Fase 6 (Dashboard Streamlit/DuckDB + ADRs de Arquitetura)."""
import sys
from pathlib import Path

import duckdb
import httpx
import pandas as pd
import pytest
from botocore.exceptions import BotoCoreError, ClientError

ROOT_DIR = Path(__file__).resolve().parents[1]
DASHBOARD_DIR = ROOT_DIR / "dashboard"
ADR_DIR = ROOT_DIR / "docs" / "adr"
sys.path.insert(0, str(DASHBOARD_DIR))

from queries import (  # noqa: E402
    create_duckdb_s3_connection,
    create_s3_client,
    fetch_catalog_with_reviews,
    fetch_category_performance,
    fetch_executive_kpis,
    fetch_omnichannel_funnel,
    inspect_s3_and_quarantine,
)

EXPECTED_ADRS = (
    "0001-polyglot-oltp-and-log-based-cdc.md",
    "0002-microbatch-parquet-and-pandera-dlq.md",
    "0003-duckdb-dbt-medallion-and-scd2.md",
    "0004-lockfree-s3-orchestration-airflow.md",
)


@pytest.mark.parametrize("adr_filename", EXPECTED_ADRS)
def test_adrs_existem_e_documentam_contexto_decisao_e_tradeoffs(adr_filename: str) -> None:
    """Garante que os 4 ADRs de arquitetura estão completos e seguem o template padrão."""
    caminho = ADR_DIR / adr_filename
    assert caminho.exists(), f"ADR ausente: {adr_filename}"
    texto = caminho.read_text(encoding="utf-8")
    assert "## Contexto" in texto
    assert "## Decisão" in texto
    assert "## Consequências e Trade-offs" in texto


def test_motor_queries_dashboard_calcula_kpis_e_funil_offline(tmp_path: Path) -> None:
    """Valida todas as queries SQL do Dashboard usando fixtures Parquet locais (sem rede)."""
    for subdir in ("fato_pedidos", "fato_itens_pedido", "fato_funil_conversao", "dim_produtos"):
        (tmp_path / subdir).mkdir(parents=True, exist_ok=True)

    pd.DataFrame(
        [
            {
                "pedido_id": "p1",
                "valor_total": 1000.0,
                "lucro_bruto_estimado": 350.0,
                "pedido_valido": True,
            },
            {
                "pedido_id": "p2",
                "valor_total": 500.0,
                "lucro_bruto_estimado": 150.0,
                "pedido_valido": True,
            },
            {
                "pedido_id": "p3",
                "valor_total": 900.0,
                "lucro_bruto_estimado": 300.0,
                "pedido_valido": False,
            },
        ]
    ).to_parquet(tmp_path / "fato_pedidos" / "data.parquet", index=False)

    pd.DataFrame(
        [
            {
                "categoria": "Informática",
                "quantidade": 2,
                "receita_bruta_item": 1500.0,
                "margem_bruta_item": 500.0,
                "status_pedido": "pago",
            }
        ]
    ).to_parquet(tmp_path / "fato_itens_pedido" / "data.parquet", index=False)

    pd.DataFrame(
        [
            {
                "session_id": "s1",
                "atingiu_page_view": 1,
                "atingiu_product_view": 1,
                "atingiu_add_to_cart": 1,
                "atingiu_checkout": 1,
                "converteu_pedido_sql": True,
            },
            {
                "session_id": "s2",
                "atingiu_page_view": 1,
                "atingiu_product_view": 1,
                "atingiu_add_to_cart": 0,
                "atingiu_checkout": 0,
                "converteu_pedido_sql": False,
            },
        ]
    ).to_parquet(tmp_path / "fato_funil_conversao" / "data.parquet", index=False)

    pd.DataFrame(
        [
            {
                "sku": "ELE-NB-001",
                "nome_produto": "Notebook Pro",
                "categoria": "Informática",
                "marca": "TechNova",
                "preco_vigente": 4299.90,
                "margem_percentual": 27.9,
                "total_avaliacoes": 8,
                "nota_media_reviews": 4.75,
                "reviews_positivos": 7,
                "eh_versao_atual": True,
            }
        ]
    ).to_parquet(tmp_path / "dim_produtos" / "data.parquet", index=False)

    con = duckdb.connect(":memory:")
    base_uri = str(tmp_path)
    kpis = fetch_executive_kpis(con, base_gold_uri=base_uri)
    cat_df = fetch_category_performance(con, base_gold_uri=base_uri)
    funnel_df = fetch_omnichannel_funnel(con, base_gold_uri=base_uri)
    catalog_df = fetch_catalog_with_reviews(con, base_gold_uri=base_uri)
    con.close()

    assert kpis["pedidos_validos"] == 2
    assert kpis["receita_brl"] == 1500.0
    assert kpis["lucro_brl"] == 500.0
    assert kpis["ticket_medio_brl"] == 750.0
    assert kpis["taxa_conversao_pct"] == 50.0
    assert len(cat_df) == 1 and cat_df.iloc[0]["categoria"] == "Informática"
    assert len(funnel_df) == 5 and int(funnel_df.iloc[-1]["sessoes"]) == 1
    assert len(catalog_df) == 1 and float(catalog_df.iloc[0]["nota_media_reviews"]) == 4.75


def test_integracao_streamlit_dashboard_e_gold_s3_ao_vivo() -> None:
    """Verifica o container Streamlit (:8501) e as consultas lock-free reais sobre s3://gold."""
    try:
        st_health = httpx.get("http://localhost:8501/_stcore/health", timeout=3.0)
        s3 = create_s3_client("http://localhost:9000")
        s3.list_buckets()
    except (httpx.HTTPError, BotoCoreError, ClientError):
        pytest.skip("Dashboard Streamlit (:8501) ou MinIO (:9000) não está ativo localmente.")

    assert st_health.status_code == 200
    assert st_health.text.strip() == "ok"

    con = create_duckdb_s3_connection("localhost:9000")
    try:
        kpis = fetch_executive_kpis(con)
        assert kpis["pedidos_validos"] >= 1
        assert kpis["receita_brl"] > 0
    finally:
        con.close()

    buckets_df, rules_df, anomalies = inspect_s3_and_quarantine(s3)
    assert len(buckets_df) == 4
    assert not rules_df.empty
    assert len(anomalies) >= 1
