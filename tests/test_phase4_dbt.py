"""Testes unitários e de integração da Fase 4 (dbt-duckdb, Deduplicação CDC, Star Schema e SCD2)."""
import os
import subprocess
import sys
import time
from decimal import Decimal
from pathlib import Path

import duckdb
import httpx
import pytest
from botocore.exceptions import BotoCoreError, ClientError

ROOT_DIR = Path(__file__).resolve().parents[1]
DBT_DIR = ROOT_DIR / "lakehouse_dbt"
sys.path.insert(0, str(DBT_DIR))
sys.path.insert(0, str(ROOT_DIR / "infra" / "minio"))

from init_buckets import create_s3_client  # noqa: E402
from run_medallion import resolver_executavel_dbt  # noqa: E402


def _run_dbt_cli(
    args: list[str],
    tmp_dir: Path,
    env_overrides: dict[str, str] | None = None,
) -> None:
    """Executa CLI do dbt isolando target/logs em tmp_dir (fora do OneDrive)."""
    dbt_bin = resolver_executavel_dbt()
    env = os.environ.copy()
    if env_overrides:
        env.update(env_overrides)

    cmd = [
        dbt_bin,
        *args,
        "--profiles-dir",
        str(DBT_DIR),
        "--project-dir",
        str(DBT_DIR),
        "--target-path",
        str(tmp_dir / "target"),
        "--log-path",
        str(tmp_dir / "logs"),
    ]
    proc = subprocess.run(
        cmd,
        cwd=str(DBT_DIR),
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Falha no dbt ({args}):\n{proc.stdout}\n{proc.stderr}"


def test_dbt_parse_valida_grafo_e_contratos_offline(tmp_path: Path) -> None:
    """Compila e valida modelos, snapshots, macros e 55 testes YAML sem depender de rede."""
    _run_dbt_cli(["parse", "--target", "ci"], tmp_path)
    assert (tmp_path / "target" / "manifest.json").exists()


def test_duckdb_deduplicacao_cdc_e_exclusao_tombstone_offline() -> None:
    """Prova em memória a lógica SQL da camada Silver: último evento vence e DELETE remove chave."""
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TABLE raw_cdc (
            id VARCHAR,
            preco_atual DOUBLE,
            _cdc_op VARCHAR,
            _cdc_ts_ms BIGINT,
            _kafka_offset BIGINT
        );
        INSERT INTO raw_cdc VALUES
            ('prod-1', 100.0, 'c', 1000, 1),
            ('prod-1', 120.0, 'u', 2000, 2),
            ('prod-2', 50.0,  'c', 1000, 3),
            ('prod-2', 50.0,  'd', 3000, 4);
        """
    )
    res = con.execute(
        """
        WITH dedup AS (
            SELECT *
            FROM raw_cdc
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY id
                ORDER BY _cdc_ts_ms DESC, _kafka_offset DESC
            ) = 1
        )
        SELECT id, preco_atual
        FROM dedup
        WHERE _cdc_op != 'd'
        ORDER BY id
        """
    ).fetchall()
    con.close()

    assert res == [("prod-1", 120.0)]


def test_integracao_medallion_dbt_scd2_e_exportacao_s3(tmp_path: Path) -> None:
    """Valida fim-a-fim: Bronze Parquet -> dbt build -> mutação SCD2 ao vivo -> Star Schema Gold."""
    s3 = create_s3_client("http://localhost:9000")
    try:
        s3.list_buckets()
        api_health = httpx.get("http://localhost:8000/health", timeout=2.5)
        if api_health.status_code != 200:
            pytest.skip("API OLTP indisponível.")
    except (BotoCoreError, ClientError, httpx.HTTPError):
        pytest.skip("Stack local (MinIO / FastAPI) não está em execução.")

    test_db = tmp_path / "scd2_verification.duckdb"
    env_vars = {"DUCKDB_PATH": str(test_db), "DUCKDB_S3_ENDPOINT": "localhost:9000"}
    selecao = ["stg_produtos", "stg_product_reviews", "snp_produtos_scd2", "dim_produtos"]

    # 1ª execução: constrói Silver + Snapshot inicial SCD2 + dim_produtos
    _run_dbt_cli(
        ["build", "--indirect-selection", "cautious", "--select", *selecao],
        tmp_path,
        env_vars,
    )

    con = duckdb.connect(str(test_db), read_only=True)
    qtd_inicial = con.execute("SELECT COUNT(*) FROM gold.dim_produtos").fetchone()[0]
    con.close()
    assert qtd_inicial >= 12

    def _contar_objetos_s3(prefixo: str) -> int:
        pag = s3.get_paginator("list_objects_v2")
        return sum(
            len(p.get("Contents", [])) for p in pag.paginate(Bucket="bronze", Prefix=prefixo)
        )

    # Contabiliza arquivos Parquet de produtos na Bronze (paginado acima do limite de 1000 do S3)
    prefixo_prod = "source=postgresql/entity=produtos/"
    arqs_antes = _contar_objetos_s3(prefixo_prod)

    # Dispara um reajuste real de preço na FastAPI para criar nova versão histórica SCD Tipo 2
    produtos = httpx.get("http://localhost:8000/produtos", timeout=5.0).json()
    alvo = produtos[0]
    novo_preco = (Decimal(str(alvo["preco_atual"])) + Decimal("3.50")).quantize(Decimal("0.01"))
    resp_patch = httpx.patch(
        f"http://localhost:8000/produtos/{alvo['id']}/preco",
        json={"preco_atual": str(novo_preco), "reposicao_estoque": 0},
        timeout=5.0,
    )
    assert resp_patch.status_code == 200

    # Aguarda de forma determinística o Bronze Ingestor persistir o novo micro-batch Parquet no S3
    prazo_s3 = time.time() + 20.0
    while time.time() < prazo_s3:
        if _contar_objetos_s3(prefixo_prod) > arqs_antes:
            break
        time.sleep(1.0)
    else:
        pytest.fail("Timeout aguardando Bronze Ingestor gravar novo Parquet de produtos no S3.")

    # 2ª execução: comprova fechamento da versão antiga e abertura da nova versão SCD Tipo 2
    _run_dbt_cli(
        ["build", "--indirect-selection", "cautious", "--select", *selecao],
        tmp_path,
        env_vars,
    )

    con = duckdb.connect(str(test_db), read_only=True)
    try:
        historico = con.execute(
            """
            SELECT preco_vigente, valid_from, valid_to, eh_versao_atual
            FROM gold.dim_produtos
            WHERE produto_id = ?
            ORDER BY valid_from ASC
            """,
            [alvo["id"]],
        ).fetchall()
    finally:
        con.close()

    assert len(historico) >= 2, "Esperava pelo menos 2 versões SCD Tipo 2 para o produto alterado!"
    assert historico[-2][2] is not None and historico[-2][3] is False
    assert historico[-1][2] is None and historico[-1][3] is True
    assert abs(float(historico[-1][0]) - float(novo_preco)) < 0.01

    # Confirma que os Parquets de saída foram materializados nos buckets silver e gold do MinIO
    silver_objs = s3.list_objects_v2(Bucket="silver").get("Contents", [])
    gold_objs = s3.list_objects_v2(Bucket="gold").get("Contents", [])
    assert len(silver_objs) >= 6
    assert len(gold_objs) >= 6
