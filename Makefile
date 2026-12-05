export PATH := /Applications/Docker.app/Contents/Resources/bin:/opt/homebrew/bin:/usr/local/bin:$(HOME)/.local/bin:$(PATH)

ENV_FLAG := $(shell [ -f $(HOME)/.env ] && echo "--env-file $(HOME)/.env")

# Select which POC to target: sfn (default) or airflow
# Supports: 'make up airflow', 'make up poc=airflow', 'make up POC=Airflow', or './etl up --poc airflow'
ifneq ($(filter airflow,$(MAKECMDGOALS)),)
  _POC := airflow
else ifneq ($(filter sfn,$(MAKECMDGOALS)),)
  _POC := sfn
else
  POC ?= $(or $(poc),sfn)
  _POC := $(shell printf '%s' '$(POC)' | tr '[:upper:]' '[:lower:]')
endif

ifneq ($(filter $(_POC),sfn airflow),$(_POC))
  $(error Invalid poc '$(_POC)'. Use sfn or airflow)
endif

.PHONY: help up down deploy destroy test test-etl list-jobs run-job query-ddb view-dashboard dashboard logs status sfn airflow

sfn airflow:
	@:

help:
	@echo "Usage: make <target> [sfn|airflow] [poc=sfn|airflow] [JOB=<job_name>] [PARAMS='<json>']"
	@echo "  (Or use './etl <target> --poc sfn|airflow')"
	@echo ""
	@echo "Lifecycle & Execution (poc=$(_POC)):"
	@echo "  make up [sfn|airflow]            - Start the selected POC stack"
	@echo "  make deploy                      - Deploy Terraform stack (sfn only)"
	@echo "  make list-jobs [sfn|airflow]     - List registered ETL jobs / Airflow DAGs"
	@echo "  make run-job [sfn|airflow]       - Run a job (e.g. make run-job airflow JOB=customer_orders)"
	@echo "  make query-ddb [sfn|airflow]     - View job run records in DynamoDB"
	@echo "  make status [sfn|airflow]        - Check stack health"
	@echo "  make logs [sfn|airflow]          - Follow container logs"
	@echo "  make destroy                     - Tear down Terraform resources (sfn only)"
	@echo "  make down [sfn|airflow]          - Stop and clean up the selected POC"
	@echo ""
	@echo "Testing & Observability:"
	@echo "  make test                        - Run pytest suite"
	@echo "  make test-etl                    - Trigger default Step Functions ETL run"
	@echo "  make dashboard                   - Launch live web dashboard (port 8080)"
	@echo "  make view-dashboard              - Inspect CloudWatch dashboard layout"

test:
	.venv/bin/pytest -v tests/

up:
ifeq ($(_POC),airflow)
	docker compose -p etl-airflow -f docker-compose.airflow.yml $(ENV_FLAG) up -d --build
	@echo "Waiting for Airflow Webserver (http://localhost:8081) to become healthy..."
	@until curl -sf http://localhost:8081/health | grep -q '"healthy"'; do sleep 2; done
	@echo "Airflow POC is up! UI: http://localhost:8081 (admin / admin)"
else
	docker compose $(ENV_FLAG) up -d
	@echo "Waiting for LocalStack to become healthy..."
	@until curl -s http://localhost:4566/_localstack/health | grep -q '"s3": "available"\|"s3": "running"'; do sleep 1; done
	@echo "Step Functions POC LocalStack is up and running."
endif

deploy:
ifeq ($(_POC),airflow)
	@echo "Airflow POC auto-discovers DAGs from src/jobs/ (no Terraform deploy needed)."
else
	cd terraform && terraform init && terraform apply -auto-approve
endif

test-etl:
	.venv/bin/python3 scripts/trigger_pipeline.py

list-jobs:
ifeq ($(_POC),airflow)
	.venv/bin/python3 scripts/trigger_airflow.py --list
else
	.venv/bin/python3 scripts/trigger_pipeline.py --list
endif

run-job:
ifeq ($(_POC),airflow)
	.venv/bin/python3 scripts/trigger_airflow.py --job $(or $(JOB),customer_orders) --params '$(or $(PARAMS),{})'
else
	.venv/bin/python3 scripts/trigger_pipeline.py --job $(or $(JOB),customer_orders) --params '$(or $(PARAMS),{})'
endif

query-ddb:
ifeq ($(_POC),airflow)
	LOCALSTACK_ENDPOINT=http://localhost:4567 .venv/bin/python3 scripts/query_dynamodb.py
else
	.venv/bin/python3 scripts/query_dynamodb.py
endif

view-dashboard:
	.venv/bin/python3 scripts/view_dashboard.py

dashboard:
	.venv/bin/python3 scripts/serve_dashboard.py

logs:
ifeq ($(_POC),airflow)
	docker compose -p etl-airflow -f docker-compose.airflow.yml logs -f airflow
else
	docker compose logs -f localstack
endif

status:
ifeq ($(_POC),airflow)
	curl -sf http://localhost:8081/health | python3 -m json.tool
	curl -sf http://localhost:4567/_localstack/health | python3 -m json.tool
else
	curl -s http://localhost:4566/_localstack/health | python3 -m json.tool
endif

destroy:
	cd terraform && terraform destroy -auto-approve

down:
ifeq ($(_POC),airflow)
	docker compose -p etl-airflow -f docker-compose.airflow.yml down -v
else
	./scripts/cleanup.sh
endif
