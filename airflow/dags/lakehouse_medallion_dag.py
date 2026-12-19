"""DAG de Orquestração Medallion do Lakehouse (Bronze S3 -> Silver -> SCD2 -> Gold Star Schema).

Boas práticas aplicadas:
- `max_active_runs=1`: impede concorrência de escrita sobre o arquivo de estado do DuckDB.
- `catchup=False`: evita tempestade de backfills desnecessários na inicialização.
- `TaskGroups` modulares com Quality Gates (`dbt test`) isolando falhas antes da camada Gold.
- Auditoria idempotente (`INSERT OR REPLACE` por `dag_run_id`) exportada para `s3://gold`.
"""
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.utils.task_group import TaskGroup

DAGS_DIR = Path(__file__).resolve().parent
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

from medallion_tasks import (  # noqa: E402
    export_silver_and_gold_to_s3,
    preflight_check_bronze_s3,
    record_audit_telemetry,
    run_dbt_step,
)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(seconds=20),
}


@dag(
    dag_id="lakehouse_medallion_pipeline",
    description="Orquestra Silver, Snapshots SCD2, Gold Star Schema, Quality Gates e Export S3",
    schedule=timedelta(minutes=15),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "medallion", "dbt", "duckdb", "scd2"],
)
def lakehouse_medallion_pipeline() -> None:
    @task(task_id="preflight_bronze_sensor")
    def step_preflight() -> dict[str, int]:
        return preflight_check_bronze_s3()

    with TaskGroup(group_id="silver_medallion") as silver_group:
        @task(task_id="dbt_run_silver")
        def step_run_silver() -> None:
            run_dbt_step(["run", "--select", "staging", "intermediate"])

        @task(task_id="dbt_test_silver_gate")
        def step_test_silver() -> None:
            run_dbt_step(["test", "--indirect-selection", "cautious", "--select", "staging"])

        step_run_silver() >> step_test_silver()

    with TaskGroup(group_id="scd2_dimensions") as scd2_group:
        @task(task_id="dbt_snapshot_scd2")
        def step_snapshots() -> None:
            run_dbt_step(["snapshot"])

        step_snapshots()

    with TaskGroup(group_id="gold_star_schema") as gold_group:
        @task(task_id="dbt_run_gold")
        def step_run_gold() -> None:
            run_dbt_step(["run", "--select", "marts"])

        @task(task_id="dbt_test_gold_gate")
        def step_test_gold() -> None:
            run_dbt_step(["test", "--select", "marts"])

        step_run_gold() >> step_test_gold()

    @task(task_id="export_medallion_parquet_s3")
    def step_export_s3() -> dict[str, int]:
        return export_silver_and_gold_to_s3()

    @task(task_id="record_pipeline_audit")
    def step_audit(preflight: dict[str, int], counts: dict[str, int]) -> dict[str, Any]:
        ctx = get_current_context()
        run_id = str(ctx.get("run_id", f"manual__{datetime.now(UTC).isoformat()}"))
        return record_audit_telemetry(dag_run_id=run_id, preflight=preflight, counts=counts)

    preflight_info = step_preflight()
    preflight_info >> silver_group >> scd2_group >> gold_group
    exported_counts = step_export_s3()
    gold_group >> exported_counts
    step_audit(preflight_info, exported_counts)


dag_instance = lakehouse_medallion_pipeline()
