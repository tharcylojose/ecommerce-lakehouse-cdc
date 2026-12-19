"""Inicializador determinístico do Apache Airflow (LocalExecutor + PostgreSQL).

Por que em Python em vez de Bash (.sh)?
Em ambientes Windows + Git, scripts `.sh` frequentemente recebem quebras de linha CRLF,
causando `/bin/bash^M: bad interpreter` dentro de containers Linux. Um bootstrapper em
Python elimina 100% desse risco, provisiona o banco `airflow_meta` de forma idempotente,
executa `airflow db migrate`, garante o usuário Admin e inicia Scheduler + Webserver.
"""
import os
import signal
import subprocess
import sys
import time

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT


def garantir_banco_metadados() -> None:
    pg_host = os.getenv("POSTGRES_HOST", "postgres")
    pg_port = int(os.getenv("POSTGRES_PORT", "5432"))
    pg_user = os.getenv("POSTGRES_USER", "lakehouse")
    pg_pwd = os.getenv("POSTGRES_PASSWORD", "lakehouse_pwd")
    meta_db = os.getenv("AIRFLOW_META_DB", "airflow_meta")

    for tentativa in range(1, 25):
        try:
            conn = psycopg2.connect(
                host=pg_host,
                port=pg_port,
                user=pg_user,
                password=pg_pwd,
                dbname="postgres",
            )
            conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
            cur = conn.cursor()
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (meta_db,))
            if not cur.fetchone():
                cur.execute(f'CREATE DATABASE "{meta_db}"')
                print(f"[Airflow Bootstrap] Banco de metadados '{meta_db}' criado.")
            else:
                print(f"[Airflow Bootstrap] Banco de metadados '{meta_db}' já existente.")
            cur.close()
            conn.close()
            return
        except psycopg2.Error as exc:
            print(f"[Airflow Bootstrap] Aguardando PostgreSQL ({tentativa}/24): {exc}")
            time.sleep(2)
    raise RuntimeError("Timeout aguardando PostgreSQL para metadados do Airflow.")


def main() -> None:
    garantir_banco_metadados()

    print("[Airflow Bootstrap] Executando migrations (airflow db migrate)...")
    subprocess.run(["airflow", "db", "migrate"], check=True)

    admin_user = os.getenv("AIRFLOW_ADMIN_USER", "admin")
    admin_pwd = os.getenv("AIRFLOW_ADMIN_PASSWORD", "admin123")
    print(f"[Airflow Bootstrap] Garantindo usuário administrador '{admin_user}'...")
    subprocess.run(
        [
            "airflow",
            "users",
            "create",
            "--username",
            admin_user,
            "--password",
            admin_pwd,
            "--firstname",
            "Lakehouse",
            "--lastname",
            "Admin",
            "--role",
            "Admin",
            "--email",
            "admin@lakehouse.local",
        ],
        check=False,
    )

    print("[Airflow Bootstrap] Iniciando Airflow Scheduler e Webserver (LocalExecutor)...")
    scheduler_proc = subprocess.Popen(["airflow", "scheduler"])
    webserver_proc = subprocess.Popen(["airflow", "webserver"])

    def encerrar(_signum: int, _frame: object) -> None:
        scheduler_proc.terminate()
        webserver_proc.terminate()
        sys.exit(0)

    signal.signal(signal.SIGTERM, encerrar)
    signal.signal(signal.SIGINT, encerrar)

    while True:
        if scheduler_proc.poll() is not None:
            webserver_proc.terminate()
            sys.exit(scheduler_proc.returncode or 1)
        if webserver_proc.poll() is not None:
            scheduler_proc.terminate()
            sys.exit(webserver_proc.returncode or 1)
        time.sleep(2)


if __name__ == "__main__":
    main()
