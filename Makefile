.PHONY: up-oltp down logs simulate test lint status

# Sobe toda a camada OLTP (Postgres + Mongo ReplicaSet + FastAPI + Simulador)
up-oltp:
	docker compose --profile oltp up -d --build

# Sobe apenas bancos + API (sem o simulador contínuo em background)
up-core:
	docker compose up -d --build postgres mongo mongo-init-replica api

# Executa um lote controlado do simulador localmente ou via container
simulate:
	docker compose run --rm --no-deps simulator python runner.py --cycles 25

# Consulta estatísticas em tempo real do OLTP (Postgres + MongoDB)
status:
	curl -s http://localhost:8000/stats/oltp | python -m json.tool

# Roda suíte de testes automatizados
test:
	pytest -v

# Roda linter e verificação de estilo
lint:
	ruff check .

# Acompanha logs em tempo real
logs:
	docker compose --profile oltp logs -f

# Derruba containers mantendo volumes
down:
	docker compose --profile oltp down

# Derruba tudo e limpa volumes (reset completo)
clean:
	docker compose --profile oltp down -v
