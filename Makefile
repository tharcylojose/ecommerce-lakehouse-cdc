.PHONY: up-oltp up-cdc up-cdc-core register-cdc cdc-status down logs simulate test lint status

# Sobe apenas a camada OLTP (Postgres + Mongo ReplicaSet + FastAPI + Simulador)
up-oltp:
	docker compose --profile oltp up -d --build

# Sobe OLTP + CDC Completo (Kafka KRaft + Debezium Connect + Conectores + Redpanda UI + Simulador)
up-cdc:
	docker compose --profile cdc up -d --build

# Sobe OLTP + CDC sem o loop infinito do simulador (ideal para testes controlados)
up-cdc-core:
	docker compose --profile cdc up -d --build postgres mongo mongo-init-replica api kafka debezium-connect debezium-init-connectors kafka-ui

# Registra ou atualiza idempotentemente os conectores Debezium
register-cdc:
	python infra/debezium/register_connectors.py

# Consulta status em tempo real dos conectores no Debezium Connect
cdc-status:
	python infra/debezium/register_connectors.py --status-only

# Sobe apenas bancos + API (sem o simulador contínuo em background)
up-core:
	docker compose up -d --build postgres mongo mongo-init-replica api

# Executa um lote controlado do simulador via container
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
	docker compose --profile cdc logs -f

# Derruba containers mantendo volumes
down:
	docker compose --profile oltp --profile cdc down

# Derruba tudo e limpa volumes (reset completo)
clean:
	docker compose --profile oltp --profile cdc down -v
