"""Simulador de jornadas de E-commerce (Funil MongoDB -> Pedidos SQL -> SCD2 -> Caos)."""
import argparse
import os
import random
import time
import uuid
from decimal import Decimal
from typing import Any

import httpx
from faker import Faker

from chaos import build_chaos_event

fake = Faker("pt_BR")

LOCAIS_BR = [
    ("São Paulo", "SP"),
    ("Campinas", "SP"),
    ("Rio de Janeiro", "RJ"),
    ("Belo Horizonte", "MG"),
    ("Curitiba", "PR"),
    ("Porto Alegre", "RS"),
    ("Recife", "PE"),
    ("Salvador", "BA"),
    ("Brasília", "DF"),
    ("Florianópolis", "SC"),
]

SEGMENTOS_ORDEM = ["bronze", "silver", "gold", "vip"]
DEVICES = ["mobile_ios", "mobile_android", "desktop_web"]
UTM_SOURCES = ["google_ads", "instagram_reels", "organic_search", "email_crm", "direct"]
METODOS_PAGAMENTO = ["pix", "cartao_credito", "boleto"]


def gerar_atributos_review_por_categoria(categoria: str) -> dict[str, Any]:
    if categoria in ("Informática", "Eletrônicos"):
        return {
            "desempenho_nota": random.randint(4, 5),
            "qualidade_construcao": random.choice(["excelente", "muito_boa", "regular"]),
            "uso_principal": random.choice(["trabalho_remoto", "estudos", "jogos", "uso_diario"]),
        }
    if categoria == "Esportes":
        return {
            "conforto": random.choice(["alto", "medio"]),
            "ajuste_tamanho": random.choice(["fiel_ao_tamanho", "um_pouco_justo", "folgado"]),
            "frequencia_treino_semanal": random.randint(2, 6),
        }
    if categoria == "Livros":
        return {
            "didatica": random.choice(["clara_e_pratica", "densa", "excelente_referencia"]),
            "nivel_recomendado": random.choice(["iniciante", "pleno", "avancado"]),
        }
    return {
        "facilidade_instalacao": random.choice(["muito_facil", "media"]),
        "custo_beneficio": random.randint(3, 5),
    }


def aguardar_api(client: httpx.Client, max_tentativas: int = 30) -> None:
    for tentativa in range(1, max_tentativas + 1):
        try:
            resp = client.get("/health", timeout=4.0)
            if resp.status_code == 200:
                print("[Simulator] API OLTP saudável e pronta.")
                return
        except httpx.HTTPError:
            pass
        print(f"[Simulator] Aguardando API subir ({tentativa}/{max_tentativas})...")
        time.sleep(2)
    raise RuntimeError("Timeout aguardando a API OLTP responder em /health.")


def garantir_base_clientes(client: httpx.Client, minimo: int = 12) -> list[dict[str, Any]]:
    clientes = client.get("/clientes?limit=100").json()
    while len(clientes) < minimo:
        cidade, estado = random.choice(LOCAIS_BR)
        novo_payload = {
            "nome": fake.name(),
            "email": f"{uuid.uuid4().hex[:8]}.{fake.user_name()}@exemplo.com.br",
            "cpf": fake.cpf(),
            "cidade": cidade,
            "estado": estado,
            "segmento": random.choice(["bronze", "bronze", "silver", "gold"]),
        }
        resp = client.post("/clientes", json=novo_payload)
        if resp.status_code == 201:
            clientes.append(resp.json())
    return clientes


def executar_ciclo(
    client: httpx.Client,
    clientes: list[dict[str, Any]],
    produtos: list[dict[str, Any]],
    chaos_rate: float,
    metricas: dict[str, int],
) -> None:
    # 1. Injeção controlada de Caos via webhook legado (testará Pandera + DLQ na Fase 3)
    if random.random() < chaos_rate:
        evento_caos = build_chaos_event()
        resp = client.post("/eventos/legacy-webhook", json=evento_caos)
        if resp.status_code == 202:
            metricas["chaos_events"] += 1
            print(f"  [CAOS] Evento anômalo injetado ({evento_caos['chaos_reason']})")

    # 2. Chance de cadastrar um cliente novo (15%)
    if random.random() < 0.15:
        cidade, estado = random.choice(LOCAIS_BR)
        resp_cli = client.post(
            "/clientes",
            json={
                "nome": fake.name(),
                "email": f"{uuid.uuid4().hex[:8]}.{fake.user_name()}@exemplo.com.br",
                "cpf": fake.cpf(),
                "cidade": cidade,
                "estado": estado,
                "segmento": "bronze",
            },
        )
        if resp_cli.status_code == 201:
            clientes.append(resp_cli.json())
            metricas["novos_clientes"] += 1

    cliente = random.choice(clientes)
    produto_foco = random.choice(produtos)
    session_id = f"sess-{uuid.uuid4().hex[:12]}"
    device = random.choice(DEVICES)
    utm = random.choice(UTM_SOURCES)

    # 3. Jornada de Navegação no MongoDB (Clickstream)
    for ev_type in ("page_view", "product_view"):
        client.post(
            "/eventos/clickstream",
            json={
                "session_id": session_id,
                "cliente_id": cliente["id"],
                "event_type": ev_type,
                "produto_sku": produto_foco["sku"],
                "categoria": produto_foco["categoria"],
                "preco_visualizado": float(produto_foco["preco_atual"]),
                "device": device,
                "utm_source": utm,
                "metadata": {"marca": produto_foco["marca"]},
            },
        )
        metricas["clickstream_validos"] += 1

    # 4. Adicionar ao carrinho (65% das visualizações)
    if random.random() < 0.65:
        client.post(
            "/eventos/clickstream",
            json={
                "session_id": session_id,
                "cliente_id": cliente["id"],
                "event_type": "add_to_cart",
                "produto_sku": produto_foco["sku"],
                "categoria": produto_foco["categoria"],
                "preco_visualizado": float(produto_foco["preco_atual"]),
                "device": device,
                "utm_source": utm,
                "metadata": {"qtd_sugerida": 1},
            },
        )
        metricas["clickstream_validos"] += 1

        # 5. Conversão em Pedido no PostgreSQL (55% dos carrinhos)
        if random.random() < 0.55:
            client.post(
                "/eventos/clickstream",
                json={
                    "session_id": session_id,
                    "cliente_id": cliente["id"],
                    "event_type": "checkout_start",
                    "produto_sku": produto_foco["sku"],
                    "categoria": produto_foco["categoria"],
                    "preco_visualizado": float(produto_foco["preco_atual"]),
                    "device": device,
                    "utm_source": utm,
                },
            )
            metricas["clickstream_validos"] += 1

            produtos_carrinho = random.sample(produtos, k=random.choice([1, 1, 2, 3]))
            if produto_foco not in produtos_carrinho:
                produtos_carrinho[0] = produto_foco

            pedido_resp = client.post(
                "/pedidos",
                json={
                    "cliente_id": cliente["id"],
                    "metodo_pagamento": random.choice(METODOS_PAGAMENTO),
                    "valor_frete": str(round(random.uniform(0, 39.90), 2)),
                    "valor_desconto": str(round(random.choice([0, 0, 15.0, 30.0]), 2)),
                    "itens": [
                        {"produto_id": p["id"], "quantidade": random.randint(1, 2)}
                        for p in produtos_carrinho
                    ],
                },
            )
            if pedido_resp.status_code == 201:
                pedido = pedido_resp.json()
                metricas["pedidos_criados"] += 1

                # Evento de compra concluída amarrando session_id (Mongo) <-> pedido_id (Postgres)
                client.post(
                    "/eventos/clickstream",
                    json={
                        "session_id": session_id,
                        "cliente_id": cliente["id"],
                        "event_type": "purchase_completed",
                        "produto_sku": produto_foco["sku"],
                        "categoria": produto_foco["categoria"],
                        "preco_visualizado": float(produto_foco["preco_atual"]),
                        "device": device,
                        "utm_source": utm,
                        "metadata": {
                            "pedido_id": pedido["id"],
                            "valor_total": float(pedido["valor_total"]),
                        },
                    },
                )
                metricas["clickstream_validos"] += 1

                # Evolução de status do pedido (gera evento UPDATE no CDC!)
                novo_status = random.choices(
                    ["pago", "enviado", "entregue", "cancelado"],
                    weights=[45, 30, 20, 5],
                    k=1,
                )[0]
                client.patch(f"/pedidos/{pedido['id']}/status", json={"status": novo_status})
                metricas["updates_status_pedido"] += 1

                # 35% dos compradores deixam avaliação rica no MongoDB
                if novo_status in ("pago", "enviado", "entregue") and random.random() < 0.35:
                    nota = random.choices([5, 4, 3, 2, 1], weights=[45, 30, 12, 8, 5], k=1)[0]
                    client.post(
                        "/eventos/reviews",
                        json={
                            "produto_sku": produto_foco["sku"],
                            "cliente_id": cliente["id"],
                            "nota": nota,
                            "titulo": (
                                "Excelente aquisição!" if nota >= 4 else "Poderia melhorar"
                            ),
                            "comentario": fake.sentence(nb_words=12),
                            "atributos_categoria": gerar_atributos_review_por_categoria(
                                produto_foco["categoria"]
                            ),
                            "tags": [produto_foco["categoria"].lower(), f"nota_{nota}"],
                        },
                    )
                    metricas["reviews_criados"] += 1

    # 6. Mutações SCD Tipo 2 (~20% dos ciclos): mudança de endereço/segmento ou reajuste de preço
    if random.random() < 0.20:
        if random.random() < 0.5:
            nova_cidade, novo_estado = random.choice(LOCAIS_BR)
            idx_seg = SEGMENTOS_ORDEM.index(cliente["segmento"])
            novo_seg = SEGMENTOS_ORDEM[min(idx_seg + 1, len(SEGMENTOS_ORDEM) - 1)]
            upd = client.patch(
                f"/clientes/{cliente['id']}",
                json={"cidade": nova_cidade, "estado": novo_estado, "segmento": novo_seg},
            )
            if upd.status_code == 200:
                cliente.update(upd.json())
                metricas["mutacoes_scd2_clientes"] += 1
        else:
            fator = Decimal(str(round(random.uniform(0.95, 1.06), 3)))
            preco_base = Decimal(str(produto_foco["preco_atual"]))
            custo_min = Decimal(str(produto_foco["custo"])) * Decimal("1.08")
            novo_preco = max(custo_min, preco_base * fator).quantize(Decimal("0.01"))
            upd_prod = client.patch(
                f"/produtos/{produto_foco['id']}/preco",
                json={"preco_atual": str(novo_preco), "reposicao_estoque": 10},
            )
            if upd_prod.status_code == 200:
                produto_foco.update(upd_prod.json())
                metricas["mutacoes_scd2_produtos"] += 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulador OLTP + SCD2 + Caos")
    parser.add_argument(
        "--cycles",
        type=int,
        default=0,
        help="Quantidade de ciclos (0 = execução contínua em background).",
    )
    args = parser.parse_args()

    base_url = os.getenv("API_BASE_URL", "http://localhost:8000")
    interval_sec = float(os.getenv("SIMULATOR_INTERVAL_SEC", "1.5"))
    chaos_rate = float(os.getenv("CHAOS_RATE", "0.08"))

    metricas = {
        "novos_clientes": 0,
        "clickstream_validos": 0,
        "pedidos_criados": 0,
        "updates_status_pedido": 0,
        "reviews_criados": 0,
        "mutacoes_scd2_clientes": 0,
        "mutacoes_scd2_produtos": 0,
        "chaos_events": 0,
    }

    with httpx.Client(base_url=base_url, timeout=10.0) as client:
        aguardar_api(client)
        produtos = client.get("/produtos").json()
        if not produtos:
            raise RuntimeError("Catálogo de produtos vazio no PostgreSQL!")
        clientes = garantir_base_clientes(client, minimo=12)

        ciclo = 0
        print(
            f"[Simulator] Iniciado contra {base_url} | "
            f"cycles={args.cycles or 'infinito'} | chaos_rate={chaos_rate:.0%}"
        )
        try:
            while args.cycles == 0 or ciclo < args.cycles:
                ciclo += 1
                executar_ciclo(client, clientes, produtos, chaos_rate, metricas)
                if ciclo % 10 == 0 or (args.cycles > 0 and ciclo == args.cycles):
                    print(f"[Simulator] Ciclo {ciclo} | Resumo parcial: {metricas}")
                if args.cycles == 0:
                    time.sleep(interval_sec)
        except KeyboardInterrupt:
            print("\n[Simulator] Encerrado pelo usuário.")

    print("\n=== RESUMO FINAL DO SIMULADOR ===")
    for chave, valor in metricas.items():
        print(f"  - {chave}: {valor}")


if __name__ == "__main__":
    main()
