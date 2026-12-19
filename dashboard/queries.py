"""Motor de consultas analíticas Lock-Free (DuckDB in-memory + httpfs -> MinIO S3 Gold).

Por que ler direto de `s3://gold/*.parquet` via DuckDB `:memory:`?
1. Zero contenção de lock: o Airflow pode estar atualizando o banco DuckDB interno
   enquanto dezenas de usuários consultam o Dashboard simultaneamente sem bloqueio.
2. Testabilidade offline: aceita `base_gold_uri` apontando tanto para `s3://gold`
   quanto para um diretório local em `tmp_path` nos testes do GitHub Actions CI.
"""
import json
import os
from collections import Counter
from typing import Any

import boto3
import duckdb
import pandas as pd
from botocore.client import Config
from botocore.exceptions import BotoCoreError, ClientError


def create_s3_client(endpoint_url: str | None = None) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url or os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"),
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )


def create_duckdb_s3_connection(s3_endpoint: str | None = None) -> duckdb.DuckDBPyConnection:
    endpoint = s3_endpoint or os.getenv("DUCKDB_S3_ENDPOINT", "localhost:9000")
    access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

    con = duckdb.connect(":memory:")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET s3_region='us-east-1';")
    con.execute(f"SET s3_endpoint='{endpoint}';")
    con.execute(f"SET s3_access_key_id='{access_key}';")
    con.execute(f"SET s3_secret_access_key='{secret_key}';")
    con.execute("SET s3_use_ssl=false;")
    con.execute("SET s3_url_style='path';")
    return con


def _gold_parquet(base_gold_uri: str, table_name: str) -> str:
    clean_base = base_gold_uri.rstrip("/").replace("\\", "/")
    return f"{clean_base}/{table_name}/data.parquet"


def fetch_executive_kpis(
    con: duckdb.DuckDBPyConnection,
    base_gold_uri: str = "s3://gold",
) -> dict[str, float]:
    pedidos_uri = _gold_parquet(base_gold_uri, "fato_pedidos")
    funil_uri = _gold_parquet(base_gold_uri, "fato_funil_conversao")

    ped_row = con.execute(
        f"""
        SELECT
            COUNT(*) FILTER (WHERE pedido_valido) AS pedidos_validos,
            COALESCE(SUM(valor_total) FILTER (WHERE pedido_valido), 0) AS receita_brl,
            COALESCE(SUM(lucro_bruto_estimado) FILTER (WHERE pedido_valido), 0) AS lucro_brl,
            COALESCE(AVG(valor_total) FILTER (WHERE pedido_valido), 0) AS ticket_medio_brl
        FROM read_parquet('{pedidos_uri}')
        """
    ).fetchone()

    fun_row = con.execute(
        f"""
        SELECT
            COUNT(*) AS total_sessoes,
            COALESCE(AVG(CASE WHEN converteu_pedido_sql THEN 100.0 ELSE 0.0 END), 0) AS conv_pct
        FROM read_parquet('{funil_uri}')
        """
    ).fetchone()

    return {
        "pedidos_validos": int(ped_row[0] or 0),
        "receita_brl": round(float(ped_row[1] or 0.0), 2),
        "lucro_brl": round(float(ped_row[2] or 0.0), 2),
        "ticket_medio_brl": round(float(ped_row[3] or 0.0), 2),
        "total_sessoes": int(fun_row[0] or 0),
        "taxa_conversao_pct": round(float(fun_row[1] or 0.0), 2),
    }


def fetch_category_performance(
    con: duckdb.DuckDBPyConnection,
    base_gold_uri: str = "s3://gold",
) -> pd.DataFrame:
    itens_uri = _gold_parquet(base_gold_uri, "fato_itens_pedido")
    return con.execute(
        f"""
        SELECT
            categoria,
            SUM(quantidade) AS unidades_vendidas,
            ROUND(SUM(receita_bruta_item), 2) AS receita_brl,
            ROUND(SUM(margem_bruta_item), 2) AS lucro_bruto_brl,
            ROUND((SUM(margem_bruta_item) / NULLIF(SUM(receita_bruta_item), 0)) * 100.0, 2)
                AS margem_pct
        FROM read_parquet('{itens_uri}')
        WHERE status_pedido != 'cancelado'
        GROUP BY categoria
        ORDER BY receita_brl DESC
        """
    ).fetchdf()


def fetch_omnichannel_funnel(
    con: duckdb.DuckDBPyConnection,
    base_gold_uri: str = "s3://gold",
) -> pd.DataFrame:
    funil_uri = _gold_parquet(base_gold_uri, "fato_funil_conversao")
    return con.execute(
        f"""
        SELECT '1. Page View (MongoDB)' AS etapa, SUM(atingiu_page_view) AS sessoes, 1 AS ordem
        FROM read_parquet('{funil_uri}')
        UNION ALL
        SELECT '2. Product View (MongoDB)', SUM(atingiu_product_view), 2
        FROM read_parquet('{funil_uri}')
        UNION ALL
        SELECT '3. Add to Cart (MongoDB)', SUM(atingiu_add_to_cart), 3
        FROM read_parquet('{funil_uri}')
        UNION ALL
        SELECT '4. Checkout Start (MongoDB)', SUM(atingiu_checkout), 4
        FROM read_parquet('{funil_uri}')
        UNION ALL
        SELECT
            '5. Pedido Faturado (PostgreSQL)',
            SUM(CASE WHEN converteu_pedido_sql THEN 1 ELSE 0 END),
            5
        FROM read_parquet('{funil_uri}')
        ORDER BY ordem ASC
        """
    ).fetchdf()


def fetch_utm_attribution(
    con: duckdb.DuckDBPyConnection,
    base_gold_uri: str = "s3://gold",
) -> pd.DataFrame:
    funil_uri = _gold_parquet(base_gold_uri, "fato_funil_conversao")
    return con.execute(
        f"""
        SELECT
            utm_source,
            device,
            COUNT(*) AS sessoes,
            SUM(CASE WHEN converteu_pedido_sql THEN 1 ELSE 0 END) AS pedidos_convertidos,
            ROUND(AVG(CASE WHEN converteu_pedido_sql THEN 100.0 ELSE 0.0 END), 2) AS conversao_pct,
            ROUND(SUM(receita_convertida_brl), 2) AS receita_brl
        FROM read_parquet('{funil_uri}')
        GROUP BY utm_source, device
        ORDER BY receita_brl DESC
        """
    ).fetchdf()


def fetch_catalog_with_reviews(
    con: duckdb.DuckDBPyConnection,
    base_gold_uri: str = "s3://gold",
) -> pd.DataFrame:
    prod_uri = _gold_parquet(base_gold_uri, "dim_produtos")
    return con.execute(
        f"""
        SELECT
            sku,
            nome_produto,
            categoria,
            marca,
            preco_vigente,
            margem_percentual,
            total_avaliacoes,
            nota_media_reviews,
            reviews_positivos
        FROM read_parquet('{prod_uri}')
        WHERE eh_versao_atual = true
        ORDER BY total_avaliacoes DESC, sku ASC
        """
    ).fetchdf()


def fetch_scd2_products_history(
    con: duckdb.DuckDBPyConnection,
    base_gold_uri: str = "s3://gold",
) -> pd.DataFrame:
    prod_uri = _gold_parquet(base_gold_uri, "dim_produtos")
    return con.execute(
        f"""
        SELECT
            sku,
            nome_produto,
            categoria,
            preco_vigente,
            margem_percentual,
            valid_from,
            valid_to,
            eh_versao_atual,
            COUNT(*) OVER (PARTITION BY produto_id) AS total_versoes_produto
        FROM read_parquet('{prod_uri}')
        ORDER BY total_versoes_produto DESC, sku ASC, valid_from DESC
        """
    ).fetchdf()


def fetch_scd2_customers_history(
    con: duckdb.DuckDBPyConnection,
    base_gold_uri: str = "s3://gold",
    limit: int = 100,
) -> pd.DataFrame:
    cli_uri = _gold_parquet(base_gold_uri, "dim_clientes")
    return con.execute(
        f"""
        WITH versionados AS (
            SELECT
                cliente_id,
                nome_cliente,
                cidade,
                estado,
                segmento,
                valid_from,
                valid_to,
                eh_versao_atual,
                COUNT(*) OVER (PARTITION BY cliente_id) AS total_versoes_cliente
            FROM read_parquet('{cli_uri}')
        )
        SELECT *
        FROM versionados
        ORDER BY total_versoes_cliente DESC, cliente_id ASC, valid_from DESC
        LIMIT {int(limit)}
        """
    ).fetchdf()


def fetch_airflow_audit_runs(
    con: duckdb.DuckDBPyConnection,
    base_gold_uri: str = "s3://gold",
) -> pd.DataFrame:
    audit_uri = _gold_parquet(base_gold_uri, "pipeline_audit_runs")
    return con.execute(
        f"""
        SELECT
            dag_run_id,
            executed_at,
            bronze_parquet_files,
            quarantine_files,
            gold_pedidos,
            gold_itens_pedido,
            gold_sessoes_funil,
            scd2_versoes_historicas,
            status
        FROM read_parquet('{audit_uri}')
        ORDER BY executed_at DESC
        """
    ).fetchdf()


def inspect_s3_and_quarantine(
    s3_client: Any,
    sample_files: int = 25,
) -> tuple[pd.DataFrame, pd.DataFrame, list[dict[str, Any]]]:
    bucket_rows: list[dict[str, Any]] = []
    for bucket in ("bronze", "silver", "gold", "quarantine"):
        total_objs = 0
        total_bytes = 0
        try:
            paginator = s3_client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket):
                for obj in page.get("Contents", []):
                    total_objs += 1
                    total_bytes += int(obj["Size"])
        except (BotoCoreError, ClientError):
            pass
        bucket_rows.append(
            {
                "bucket": f"s3://{bucket}",
                "arquivos": total_objs,
                "volume_kb": round(total_bytes / 1024.0, 1),
            }
        )

    rule_counter: Counter[str] = Counter()
    recent_anomalies: list[dict[str, Any]] = []

    try:
        q_objs = s3_client.list_objects_v2(Bucket="quarantine", MaxKeys=200).get("Contents", [])
        q_sorted = sorted(q_objs, key=lambda o: o["LastModified"], reverse=True)[:sample_files]
        for obj in q_sorted:
            body = s3_client.get_object(Bucket="quarantine", Key=obj["Key"])["Body"].read()
            for line in body.decode("utf-8", errors="replace").strip().splitlines():
                if not line:
                    continue
                parsed = json.loads(line)
                for reason in parsed.get("failure_reasons", []):
                    col = reason.get("column", "unknown")
                    chk = reason.get("check", "unknown")
                    rule_counter[f"{col} -> {chk}"] += 1
                if len(recent_anomalies) < 15:
                    recent_anomalies.append(parsed)
    except (BotoCoreError, ClientError):
        pass

    rules_df = pd.DataFrame(
        [{"regra_violada": k, "ocorrencias_amostra": v} for k, v in rule_counter.most_common()]
    )
    return pd.DataFrame(bucket_rows), rules_df, recent_anomalies
