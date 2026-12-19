.PHONY: up-full up-dashboard up-oltp up-cdc up-cdc-core up-lakehouse up-orchestration trigger-dag ingest-bronze lakehouse-status dbt-build dbt-parse register-cdc cdc-status down logs simulate test lint status

# Sobe TODA a plataforma fim-a-fim (11 containers: OLTP + CDC + MinIO/DLQ + Airflow + Dashboard Streamlit)
up-full:
	docker compose --profile full up -d --build

# Sobe/atualiza apenas o container do Dashboard Streamlit (:8501)
up-dashboard:
	docker compose --profile viz up -d --build dashboard

up-oltp:
	docker compose --profile oltp up -d --build

up-cdc:
	docker compose --profile cdc up -d --build

up-cdc-core:
	docker compose --profile cdc up -d --build postgres mongo mongo-init-replica api kafka debezium-connect debezium-init-connectors kafka-ui

up-lakehouse:
	docker compose --profile lakehouse up -d --build

up-orchestration:
	docker compose --profile orchestration up -d --build

trigger-dag:
	curl -s -u admin:admin123 -X POST -H "Content-Type: application/json" -d '{}' http://localhost:8088/api/v1/dags/lakehouse_medallion_pipeline/dagRuns | python -m json.tool

ingest-bronze:
	docker compose --profile lakehouse run --rm --no-deps bronze-ingestor python ingestor.py --drain

lakehouse-status:
	python infra/minio/init_buckets.py --status-only

dbt-build:
	python lakehouse_dbt/run_medallion.py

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
	docker compose --profile full logs -f

down:
	docker compose --profile oltp --profile cdc --profile lakehouse --profile orchestration --profile viz --profile full down

clean:
	docker compose --profile oltp --profile cdc --profile lakehouse --profile orchestration --profile viz --profile full down -v
