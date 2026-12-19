"""Funções puras de orquestração Medallion executadas pelas tasks do Apache Airflow.

Manter a lógica de negócio e infraestrutura desacoplada dos operadores do Airflow
é uma prática recomendada de Engenharia de Dados: permite testar unitariamente todas
as etapas em qualquer SO (Windows/Linux/CI) sem acoplamento ao runtime POSIX do Airflow.
"""
import os
import subprocess
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3
import duckdb
from botocore.client import Config

EXPECTED_BRONZE_ENTITIES = (
    "source=postgresql/entity=clientes/",
    "source=postgresql/entity=produtos/",
    "source=postgresql/entity=pedidos/",
    "source=postgresql/entity=itens_pedido/",
    "source=mongodb/entity=clickstream_events/",
    "source=mongodb/entity=product_reviews/",
)

SILVER_TABLES = (
    "stg_clientes",
    "stg_produtos",
    "stg_pedidos",
    "stg_itens_pedido",
    "stg_clickstream_events",
    "stg_product_reviews",
)

GOLD_TABLES = (
    "dim_calendario",
    "dim_clientes",
    "dim_produtos",
    "fato_pedidos",
    "fato_itens_pedido",
    "fato_funil_conversao",
)


def _create_s3_client() -> Any:
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"),
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )


def _configure_duckdb_s3(con: duckdb.DuckDBPyConnection) -> None:
    s3_endpoint = os.getenv("DUCKDB_S3_ENDPOINT", "minio:9000")
    access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET s3_region='us-east-1';")
    con.execute(f"SET s3_endpoint='{s3_endpoint}';")
    con.execute(f"SET s3_access_key_id='{access_key}';")
    con.execute(f"SET s3_secret_access_key='{secret_key}';")
    con.execute("SET s3_use_ssl=false;")
    con.execute("SET s3_url_style='path';")


def preflight_check_bronze_s3() -> dict[str, int]:
    """Verifica disponibilidade do MinIO e presença de Parquets para todas as 6 entidades."""
    s3 = _create_s3_client()
    faltantes: list[str] = []

    for prefix in EXPECTED_BRONZE_ENTITIES:
        resp = s3.list_objects_v2(Bucket="bronze", Prefix=prefix, MaxKeys=1)
        if resp.get("KeyCount", 0) == 0:
            faltantes.append(prefix)

    if faltantes:
        raise RuntimeError(f"Entidades sem arquivos Parquet em s3://bronze: {faltantes}")

    paginator = s3.get_paginator("list_objects_v2")
    bronze_count = sum(
        len(page.get("Contents", [])) for page in paginator.paginate(Bucket="bronze")
    )
    quarantine_count = sum(
        len(page.get("Contents", [])) for page in paginator.paginate(Bucket="quarantine")
    )

    resumo = {"bronze_files": bronze_count, "quarantine_files": quarantine_count}
    print(f"[Preflight Sensor] Bronze íntegra e pronta para transformação: {resumo}")
    return resumo


def run_dbt_step(dbt_args: list[str]) -> None:
    """Executa um subcomando do dbt usando o venv isolado do container ou PATH."""
    project_dir = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/lakehouse_dbt")
    db_path = os.getenv("DUCKDB_PATH", "/opt/airflow/lakehouse_data/lakehouse.duckdb")
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)

    isolated_dbt = Path("/opt/airflow/dbt_venv/bin/dbt")
    dbt_bin = str(isolated_dbt) if isolated_dbt.exists() else "dbt"

    tmp_base = Path(tempfile.gettempdir()) / "lakehouse_airflow_dbt"
    target_dir = tmp_base / "target"
    logs_dir = tmp_base / "logs"
    target_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)

    cmd = [
        dbt_bin,
        *dbt_args,
        "--profiles-dir",
        project_dir,
        "--project-dir",
        project_dir,
        "--target-path",
        str(target_dir),
        "--log-path",
        str(logs_dir),
    ]
    print(f"[Airflow dbt] Executando: {' '.join(cmd)}")
    proc = subprocess.run(
        cmd,
        cwd=project_dir,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=False,
    )
    print(proc.stdout)
    if proc.returncode != 0:
        raise RuntimeError(f"Falha no dbt ({dbt_args}):\n{proc.stdout}\n{proc.stderr}")


def export_silver_and_gold_to_s3() -> dict[str, int]:
    """Exporta todas as tabelas Silver e Gold em Parquet Snappy para os buckets do MinIO."""
    db_path = os.getenv("DUCKDB_PATH", "/opt/airflow/lakehouse_data/lakehouse.duckdb")
    con = duckdb.connect(db_path)
    try:
        _configure_duckdb_s3(con)
        metricas: dict[str, int] = {}

        for tbl in SILVER_TABLES:
            qtd = con.execute(f"SELECT COUNT(*) FROM silver.{tbl}").fetchone()[0]
            metricas[f"silver.{tbl}"] = int(qtd)
            con.execute(
                f"COPY silver.{tbl} TO 's3://silver/{tbl}/data.parquet' "
                "(FORMAT PARQUET, COMPRESSION SNAPPY, OVERWRITE_OR_IGNORE true)"
            )

        for tbl in GOLD_TABLES:
            qtd = con.execute(f"SELECT COUNT(*) FROM gold.{tbl}").fetchone()[0]
            metricas[f"gold.{tbl}"] = int(qtd)
            con.execute(
                f"COPY gold.{tbl} TO 's3://gold/{tbl}/data.parquet' "
                "(FORMAT PARQUET, COMPRESSION SNAPPY, OVERWRITE_OR_IGNORE true)"
            )

        scd2_fechadas = con.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM gold.dim_clientes WHERE NOT eh_versao_atual) +
                (SELECT COUNT(*) FROM gold.dim_produtos WHERE NOT eh_versao_atual)
            """
        ).fetchone()[0]
        metricas["scd2_historical_versions"] = int(scd2_fechadas or 0)
        print(f"[S3 Exporter] Exportação Parquet concluída: {metricas}")
        return metricas
    finally:
        con.close()


def record_audit_telemetry(
    dag_run_id: str,
    preflight: dict[str, int],
    counts: dict[str, int],
    db_path: str | None = None,
    export_s3: bool = True,
) -> dict[str, Any]:
    """Registra telemetria da execução de forma idempotente (INSERT OR REPLACE por dag_run_id)."""
    resolved_db = db_path or os.getenv(
        "DUCKDB_PATH", "/opt/airflow/lakehouse_data/lakehouse.duckdb"
    )
    con = duckdb.connect(resolved_db)
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS gold;")
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS gold.pipeline_audit_runs (
                dag_run_id VARCHAR PRIMARY KEY,
                executed_at TIMESTAMPTZ NOT NULL,
                bronze_parquet_files BIGINT NOT NULL,
                quarantine_files BIGINT NOT NULL,
                gold_pedidos BIGINT NOT NULL,
                gold_itens_pedido BIGINT NOT NULL,
                gold_sessoes_funil BIGINT NOT NULL,
                scd2_versoes_historicas BIGINT NOT NULL,
                status VARCHAR NOT NULL
            );
            """
        )

        agora = datetime.now(UTC).isoformat()
        registro = {
            "dag_run_id": dag_run_id,
            "executed_at": agora,
            "bronze_parquet_files": int(preflight.get("bronze_files", 0)),
            "quarantine_files": int(preflight.get("quarantine_files", 0)),
            "gold_pedidos": int(counts.get("gold.fato_pedidos", 0)),
            "gold_itens_pedido": int(counts.get("gold.fato_itens_pedido", 0)),
            "gold_sessoes_funil": int(counts.get("gold.fato_funil_conversao", 0)),
            "scd2_versoes_historicas": int(counts.get("scd2_historical_versions", 0)),
            "status": "SUCCESS",
        }

        con.execute(
            """
            INSERT OR REPLACE INTO gold.pipeline_audit_runs VALUES (
                ?, CAST(? AS TIMESTAMPTZ), ?, ?, ?, ?, ?, ?, ?
            )
            """,
            [
                registro["dag_run_id"],
                registro["executed_at"],
                registro["bronze_parquet_files"],
                registro["quarantine_files"],
                registro["gold_pedidos"],
                registro["gold_itens_pedido"],
                registro["gold_sessoes_funil"],
                registro["scd2_versoes_historicas"],
                registro["status"],
            ],
        )

        if export_s3:
            _configure_duckdb_s3(con)
            con.execute(
                "COPY gold.pipeline_audit_runs TO 's3://gold/pipeline_audit_runs/data.parquet' "
                "(FORMAT PARQUET, COMPRESSION SNAPPY, OVERWRITE_OR_IGNORE true)"
            )

        print(f"[Audit Telemetry] Execução registrada com sucesso: {registro}")
        return registro
    finally:
        con.close()
