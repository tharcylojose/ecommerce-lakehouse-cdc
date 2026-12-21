"""Testes unitários e de integração da Fase 5 (Apache Airflow LocalExecutor + Idempotência)."""
import ast
import io
import sys
import time
import uuid
from pathlib import Path

import duckdb
import httpx
import pyarrow.parquet as pq
import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
DAGS_DIR = ROOT_DIR / "airflow" / "dags"
sys.path.insert(0, str(DAGS_DIR))
sys.path.insert(0, str(ROOT_DIR / "infra" / "minio"))

from init_buckets import create_s3_client  # noqa: E402
from medallion_tasks import record_audit_telemetry  # noqa: E402


def test_estrutura_ast_dag_airflow_aplica_boas_praticas_producao() -> None:
    """Inspeciona a AST da DAG garantindo catchup=False, max_active_runs=1 e TaskGroups."""
    dag_file = DAGS_DIR / "lakehouse_medallion_dag.py"
    source = dag_file.read_text(encoding="utf-8")
    tree = ast.parse(source)

    assert 'dag_id="lakehouse_medallion_pipeline"' in source
    assert "catchup=False" in source
    assert "max_active_runs=1" in source

    for group_name in ("silver_medallion", "scd2_dimensions", "gold_star_schema"):
        assert group_name in source, f"TaskGroup '{group_name}' ausente na DAG!"

    # Garante que não existem credenciais hardcoded dentro do código da DAG
    assert "lakehouse_pwd" not in source
    assert "minioadmin123" not in source
    assert isinstance(tree, ast.Module)


def test_telemetria_auditoria_duckdb_eh_idempotente_por_dag_run_id(tmp_path: Path) -> None:
    """Reexecutar a task de auditoria com o mesmo dag_run_id não duplica registros."""
    test_db = str(tmp_path / "audit_test.duckdb")
    preflight = {"bronze_files": 120, "quarantine_files": 5}
    counts = {
        "gold.fato_pedidos": 42,
        "gold.fato_itens_pedido": 85,
        "gold.fato_funil_conversao": 130,
        "scd2_historical_versions": 3,
    }

    record_audit_telemetry("manual__run_001", preflight, counts, db_path=test_db, export_s3=False)
    record_audit_telemetry("manual__run_001", preflight, counts, db_path=test_db, export_s3=False)

    con = duckdb.connect(test_db, read_only=True)
    total_linhas = con.execute("SELECT COUNT(*) FROM gold.pipeline_audit_runs").fetchone()[0]
    status = con.execute(
        "SELECT status, gold_pedidos FROM gold.pipeline_audit_runs "
        "WHERE dag_run_id = 'manual__run_001'"
    ).fetchone()
    con.close()

    assert total_linhas == 1
    assert status == ("SUCCESS", 42)


def _disparar_e_aguardar_dag_run(
    client: httpx.Client,
    dag_id: str,
    timeout_sec: float = 300.0,
) -> str:
    run_id = f"pytest_idempotency_{uuid.uuid4().hex[:10]}"
    resp = client.post(
        f"/api/v1/dags/{dag_id}/dagRuns",
        json={"dag_run_id": run_id},
    )
    assert resp.status_code in (200, 201), f"Erro ao disparar DAG: {resp.text}"

    prazo = time.time() + timeout_sec
    ultimo_estado = "queued"
    while time.time() < prazo:
        try:
            st_resp = client.get(f"/api/v1/dags/{dag_id}/dagRuns/{run_id}")
        except httpx.HTTPError:
            time.sleep(3.0)
            continue
        assert st_resp.status_code == 200
        ultimo_estado = st_resp.json().get("state", "unknown")
        if ultimo_estado == "success":
            return run_id
        if ultimo_estado == "failed":
            pytest.fail(f"DAG run '{run_id}' falhou no Airflow!")
        time.sleep(3.0)

    pytest.fail(f"Timeout aguardando DAG run '{run_id}' concluir (estado={ultimo_estado}).")


def test_integracao_airflow_dupla_execucao_idempotente_via_rest_api() -> None:
    """Dispara a DAG 2x seguidas na REST API do Airflow e comprova zero duplicação na Gold."""
    dag_id = "lakehouse_medallion_pipeline"
    auth = ("admin", "admin123")

    with httpx.Client(base_url="http://localhost:8088", auth=auth, timeout=30.0) as client:
        try:
            health = client.get("/health")
            if health.status_code != 200:
                pytest.skip("Airflow Webserver ainda não está saudável.")
        except httpx.HTTPError:
            pytest.skip("Container do Airflow não está em execução em localhost:8088.")

        # Aguarda o Scheduler registrar a DAG no banco de metadados
        for _ in range(15):
            dag_resp = client.get(f"/api/v1/dags/{dag_id}")
            if dag_resp.status_code == 200:
                break
            time.sleep(2.0)
        else:
            pytest.fail(f"DAG '{dag_id}' não apareceu no catálogo do Airflow.")

        # Despausa a DAG e executa 2 runs completas consecutivas
        unpause = client.patch(f"/api/v1/dags/{dag_id}", json={"is_paused": False})
        assert unpause.status_code == 200

        run_1 = _disparar_e_aguardar_dag_run(client, dag_id)
        run_2 = _disparar_e_aguardar_dag_run(client, dag_id)

    # Inspeciona os Parquets materializados no bucket s3://gold pelo Airflow
    s3 = create_s3_client("http://localhost:9000")
    raw_pedidos = s3.get_object(Bucket="gold", Key="fato_pedidos/data.parquet")["Body"].read()
    tbl_pedidos = pq.read_table(io.BytesIO(raw_pedidos))
    pedido_ids = tbl_pedidos.column("pedido_id").to_pylist()

    # Prova matemática de idempotência: nenhuma chave primária duplicada após 2 runs seguidas!
    assert len(pedido_ids) >= 1
    assert len(pedido_ids) == len(set(pedido_ids)), "Foram detectados pedidos duplicados na Gold!"

    raw_audit = s3.get_object(Bucket="gold", Key="pipeline_audit_runs/data.parquet")["Body"].read()
    tbl_audit = pq.read_table(io.BytesIO(raw_audit))
    logged_runs = set(tbl_audit.column("dag_run_id").to_pylist())
    assert run_1 in logged_runs
    assert run_2 in logged_runs
