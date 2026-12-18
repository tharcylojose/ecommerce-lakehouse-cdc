"""Provisionador idempotente e inspetor dos buckets S3 (MinIO) do Data Lakehouse.

Buckets criados:
- bronze: eventos CDC validados, gravados em Parquet (Snappy) com particionamento Hive.
- silver: tabelas limpas e deduplicadas.
- gold: modelo dimensional Star Schema (fatos e dimensões exportadas).
- quarantine: eventos barrados pelo Data Quality Gate (Pandera) com metadados forenses da falha.
"""
import argparse
import os
import time
from typing import Any

import boto3
from botocore.client import Config
from botocore.exceptions import BotoCoreError, ClientError

LAKEHOUSE_BUCKETS = ("bronze", "silver", "gold", "quarantine")


def create_s3_client(endpoint_url: str | None = None) -> Any:
    endpoint = endpoint_url or os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )


def aguardar_minio(s3_client: Any, max_tentativas: int = 25) -> None:
    for tentativa in range(1, max_tentativas + 1):
        try:
            s3_client.list_buckets()
            print("[MinIO Init] Serviço S3 respondendo e pronto.")
            return
        except (BotoCoreError, ClientError):
            print(f"[MinIO Init] Aguardando MinIO iniciar ({tentativa}/{max_tentativas})...")
            time.sleep(2)
    raise RuntimeError("Timeout aguardando MinIO responder na porta S3.")


def garantir_buckets(s3_client: Any) -> None:
    existentes = {b["Name"] for b in s3_client.list_buckets().get("Buckets", [])}
    for bucket in LAKEHOUSE_BUCKETS:
        if bucket in existentes:
            print(f"  - Bucket '{bucket}' já existe (idempotente).")
        else:
            s3_client.create_bucket(Bucket=bucket)
            print(f"  - Bucket '{bucket}' criado com sucesso.")


def exibir_resumo_buckets(s3_client: Any) -> dict[str, dict[str, int]]:
    resumo: dict[str, dict[str, int]] = {}
    print("\n=== STATUS DO DATA LAKEHOUSE (MinIO S3) ===")
    for bucket in LAKEHOUSE_BUCKETS:
        paginator = s3_client.get_paginator("list_objects_v2")
        total_arquivos = 0
        total_bytes = 0
        try:
            for page in paginator.paginate(Bucket=bucket):
                for obj in page.get("Contents", []):
                    total_arquivos += 1
                    total_bytes += int(obj["Size"])
        except ClientError:
            pass

        resumo[bucket] = {"objects": total_arquivos, "bytes": total_bytes}
        kb = total_bytes / 1024
        print(f"  - s3://{bucket:<12} | arquivos: {total_arquivos:<5} | volume: {kb:.1f} KB")
    return resumo


def main() -> None:
    parser = argparse.ArgumentParser(description="Inicializa ou inspeciona buckets do MinIO")
    parser.add_argument(
        "--status-only",
        action="store_true",
        help="Apenas lista a quantidade de objetos e tamanho de cada bucket.",
    )
    args = parser.parse_args()

    s3 = create_s3_client()
    aguardar_minio(s3)

    if not args.status_only:
        garantir_buckets(s3)

    exibir_resumo_buckets(s3)


if __name__ == "__main__":
    main()
