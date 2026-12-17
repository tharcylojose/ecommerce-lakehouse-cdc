"""Registrador idempotente dos conectores Debezium (PostgreSQL + MongoDB) via REST API.

Utiliza PUT /connectors/{name}/config para garantir idempotência real:
- Se o conector não existir, cria (201 Created).
- Se já existir, atualiza sua configuração sem erro 409 Conflict (200 OK).
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

CONNECTOR_FILES = (
    "postgres-connector.json",
    "mongo-connector.json",
)


def http_json(method: str, url: str, payload: dict[str, Any] | None = None) -> tuple[int, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        url=url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        raw = resp.read().decode("utf-8")
        return resp.status, (json.loads(raw) if raw else {})


def aguardar_connect_online(base_url: str, max_tentativas: int = 35) -> None:
    for tentativa in range(1, max_tentativas + 1):
        try:
            status_code, _ = http_json("GET", f"{base_url}/connectors")
            if status_code == 200:
                print(f"[CDC Init] Kafka Connect ativo em {base_url}.")
                return
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            pass
        print(f"[CDC Init] Aguardando Kafka Connect ({tentativa}/{max_tentativas})...")
        time.sleep(2)
    raise RuntimeError(f"Timeout aguardando Kafka Connect em {base_url}")


def carregar_definicao(caminho: Path) -> tuple[str, dict[str, str]]:
    conteudo = json.loads(caminho.read_text(encoding="utf-8"))
    nome: str = conteudo["name"]
    config: dict[str, str] = dict(conteudo["config"])

    # Sobrescreve credenciais do PostgreSQL via variáveis de ambiente se presentes
    if nome == "postgres-oltp-connector":
        config["database.user"] = os.getenv("POSTGRES_USER", config["database.user"])
        config["database.password"] = os.getenv("POSTGRES_PASSWORD", config["database.password"])
        config["database.dbname"] = os.getenv("POSTGRES_DB", config["database.dbname"])

    return nome, config


def registrar_ou_atualizar(base_url: str, nome: str, config: dict[str, str]) -> None:
    status_code, _ = http_json("PUT", f"{base_url}/connectors/{nome}/config", payload=config)
    acao = "criado" if status_code == 201 else "atualizado"
    print(f"[CDC Init] Conector '{nome}' {acao} com sucesso (HTTP {status_code}).")


def verificar_status(base_url: str, nomes: list[str], aguardar_running: bool = True) -> bool:
    limite = 20 if aguardar_running else 1
    for _ in range(limite):
        todos_ok = True
        for nome in nomes:
            try:
                _, status_body = http_json("GET", f"{base_url}/connectors/{nome}/status")
            except urllib.error.HTTPError as exc:
                print(f"[CDC Status] Conector '{nome}' ainda não encontrado (HTTP {exc.code}).")
                todos_ok = False
                continue

            conn_state = status_body.get("connector", {}).get("state", "UNKNOWN")
            tasks = status_body.get("tasks", [])
            task_states = [t.get("state", "UNKNOWN") for t in tasks]

            print(f"  - {nome}: connector={conn_state} | tasks={task_states}")

            for t in tasks:
                if t.get("state") == "FAILED":
                    trace = t.get("trace", "Sem stacktrace")
                    raise RuntimeError(f"Task FAILED no conector '{nome}':\n{trace}")

            if conn_state != "RUNNING" or not tasks or any(s != "RUNNING" for s in task_states):
                todos_ok = False

        if todos_ok:
            return True
        if aguardar_running:
            time.sleep(2)

    return False


def main() -> None:
    parser = argparse.ArgumentParser(description="Gerencia conectores Debezium CDC")
    parser.add_argument(
        "--status-only",
        action="store_true",
        help="Apenas consulta o status atual dos conectores sem registrar.",
    )
    args = parser.parse_args()

    base_url = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083").rstrip("/")
    pasta_atual = Path(__file__).resolve().parent

    aguardar_connect_online(base_url)

    definicoes = [carregar_definicao(pasta_atual / arq) for arq in CONNECTOR_FILES]
    nomes = [nome for nome, _ in definicoes]

    if args.status_only:
        ok = verificar_status(base_url, nomes, aguardar_running=False)
        sys.exit(0 if ok else 1)

    for nome, config in definicoes:
        registrar_ou_atualizar(base_url, nome, config)

    print("[CDC Init] Validando estado RUNNING das tasks...")
    if not verificar_status(base_url, nomes, aguardar_running=True):
        raise RuntimeError("Nem todas as tasks entraram em estado RUNNING dentro do tempo limite.")

    print("[CDC Init] Todos os conectores CDC estão RUNNING e capturando eventos!")


if __name__ == "__main__":
    main()
