.PHONY: up-oltp up-cdc up-cdc-core up-lakehouse ingest-bronze lakehouse-status dbt-build dbt-parse register-cdc cdc-status down logs simulate test lint status

up-oltp:
	docker compose --profile oltp up -d --build

up-cdc:
	docker compose --profile cdc up -d --build

up-cdc-core:
	docker compose --profile cdc up -d --build postgres mongo mongo-init-replica api kafka debezium-connect debezium-init-connectors kafka-ui

up-lakehouse:
	docker compose --profile lakehouse up -d --build

ingest-bronze:
	docker compose --profile lakehouse run --rm --no-deps bronze-ingestor python ingestor.py --drain

lakehouse-status:
	python infra/minio/init_buckets.py --status-only

# Executa transformação Medallion completa (Silver -> SCD2 Snapshots -> Gold Star Schema + Testes dbt + Export S3)
dbt-build:
	python lakehouse_dbt/run_medallion.py

# Compila e valida grafo dbt sem rede
dbt-parse:
	dbt parse --target ci --profiles-dir lakehouse_dbt --project-dir lakehouse_dbt

register-cdc:
	python infra/debezium/register_connectors.py

cdc-status:
	python infra/debezium/register_connectors.py --status-only

up-core:
	docker compose up -d --build postgres mongo mongo-init-replica api

simulate:
	docker compose run --rm --no-deps simulator python runner.py --cycles 25

status:
	curl -s http://localhost:8000/stats/oltp | python -m json.tool

test:
	pytest -v

lint:
	ruff check .

logs:
	docker compose --profile lakehouse logs -f

down:
	docker compose --profile oltp --profile cdc --profile lakehouse down

clean:
	docker compose --profile oltp --profile cdc --profile lakehouse down -v
