"""Executor completo da Arquitetura Medallion (Silver -> SCD2 Snapshots -> Gold -> Export S3).

Fluxo executado:
1. `dbt build`: executa na ordem topológica exata do grafo:
   - Modelos `silver` (`stg_*`) lendo Parquet particionado de `s3://bronze`
   - Testes de contrato da camada `silver`
   - Snapshots `SCD Tipo 2` (`snp_clientes_scd2`, `snp_produtos_scd2`)
   - Modelos `intermediate` e `gold` (`dim_*`, `fato_*`)
   - Testes de unicidade, valores aceitos e integridade referencial do Star Schema
2. Exportação Parquet (Snappy) das tabelas `silver` e `gold` de volta para os buckets
   `s3://silver` e `s3://gold` no MinIO via extensão nativa `httpfs` do DuckDB.
"""
import os
import subprocess
import sys
from pathlib import Path

import duckdb

DBT_DIR = Path(__file__).resolve().parent
ROOT_DIR = DBT_DIR.parent

SILVER_TABLES = [
    "stg_clientes",
    "stg_produtos",
    "stg_pedidos",
    "stg_itens_pedido",
    "stg_clickstream_events",
    "stg_product_reviews",
]

GOLD_TABLES = [
    "dim_calendario",
    "dim_clientes",
    "dim_produtos",
    "fato_pedidos",
    "fato_itens_pedido",
    "fato_funil_conversao",
]


def resolver_executavel_dbt() -> str:
    candidato_win = ROOT_DIR / ".venv" / "Scripts" / "dbt.exe"
    if candidato_win.exists():
        return str(candidato_win)
    candidato_unix = ROOT_DIR / ".venv" / "bin" / "dbt"
    if candidato_unix.exists():
        return str(candidato_unix)
    return "dbt"


def executar_dbt_build(
    db_path: Path,
    s3_endpoint: str,
    select: str | None = None,
) -> None:
    dbt_bin = resolver_executavel_dbt()
    env = os.environ.copy()
    env["DUCKDB_PATH"] = str(db_path)
    env["DUCKDB_S3_ENDPOINT"] = s3_endpoint

    cmd = [dbt_bin, "build", "--profiles-dir", str(DBT_DIR), "--project-dir", str(DBT_DIR)]
    if select:
        cmd.extend(["--select", select])
    print(f"[Medallion Runner] Executando: {' '.join(cmd)}")
    proc = subprocess.run(
        cmd,
        cwd=str(DBT_DIR),
        env=env,
        stdin=subprocess.DEVNULL,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"dbt build falhou com código de saída {proc.returncode}")


def exportar_camadas_para_minio(db_path: Path, s3_endpoint: str) -> dict[str, int]:
    access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

    con = duckdb.connect(str(db_path))
    try:
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute("SET s3_region='us-east-1';")
        con.execute(f"SET s3_endpoint='{s3_endpoint}';")
        con.execute(f"SET s3_access_key_id='{access_key}';")
        con.execute(f"SET s3_secret_access_key='{secret_key}';")
        con.execute("SET s3_use_ssl=false;")
        con.execute("SET s3_url_style='path';")

        contagens: dict[str, int] = {}

        print("\n=== EXPORTANDO PARQUET PARA MINIO (SILVER & GOLD) ===")
        for tbl in SILVER_TABLES:
            qtd = con.execute(f"SELECT COUNT(*) FROM silver.{tbl}").fetchone()[0]
            contagens[f"silver.{tbl}"] = int(qtd)
            destino = f"s3://silver/{tbl}/data.parquet"
            con.execute(
                f"COPY silver.{tbl} TO '{destino}' "
                "(FORMAT PARQUET, COMPRESSION SNAPPY, OVERWRITE_OR_IGNORE true)"
            )
            print(f"  - silver.{tbl:<24} -> {destino:<45} ({qtd} linhas)")

        for tbl in GOLD_TABLES:
            qtd = con.execute(f"SELECT COUNT(*) FROM gold.{tbl}").fetchone()[0]
            contagens[f"gold.{tbl}"] = int(qtd)
            destino = f"s3://gold/{tbl}/data.parquet"
            con.execute(
                f"COPY gold.{tbl} TO '{destino}' "
                "(FORMAT PARQUET, COMPRESSION SNAPPY, OVERWRITE_OR_IGNORE true)"
            )
            print(f"  - gold.{tbl:<24} -> {destino:<45} ({qtd} linhas)")

        # Estatísticas de versões históricas SCD Tipo 2
        versoes_cli = con.execute(
            "SELECT COUNT(*), SUM(CASE WHEN NOT eh_versao_atual THEN 1 ELSE 0 END) "
            "FROM gold.dim_clientes"
        ).fetchone()
        versoes_prod = con.execute(
            "SELECT COUNT(*), SUM(CASE WHEN NOT eh_versao_atual THEN 1 ELSE 0 END) "
            "FROM gold.dim_produtos"
        ).fetchone()
        hist_cli = versoes_cli[1] or 0
        hist_prod = versoes_prod[1] or 0
        print(
            f"\n[SCD Tipo 2] dim_clientes: {versoes_cli[0]} registros "
            f"({hist_cli} versões históricas fechadas)"
        )
        print(
            f"[SCD Tipo 2] dim_produtos: {versoes_prod[0]} registros "
            f"({hist_prod} versões históricas fechadas)"
        )
        return contagens
    finally:
        con.close()


def run_pipeline() -> dict[str, int]:
    data_dir = ROOT_DIR / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    db_path = Path(os.getenv("DUCKDB_PATH", str(data_dir / "lakehouse.duckdb"))).resolve()
    s3_endpoint = os.getenv("DUCKDB_S3_ENDPOINT", "localhost:9000")

    executar_dbt_build(db_path, s3_endpoint)
    return exportar_camadas_para_minio(db_path, s3_endpoint)


if __name__ == "__main__":
    try:
        run_pipeline()
    except Exception as exc:
        print(f"[Medallion Runner] ERRO: {exc}", file=sys.stderr)
        sys.exit(1)
