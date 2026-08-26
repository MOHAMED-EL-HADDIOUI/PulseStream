# ====================================================================
# PulseStream Makefile
# Thin wrappers around docker compose + python scripts.
# Windows without make: run the underlying command directly
# (every target is a single line).
# ====================================================================

COMPOSE_FILE := infra/docker/docker-compose.yml
COMPOSE      := docker compose -f $(COMPOSE_FILE)
P_CORE       := --profile core
P_STREAM     := --profile streaming
P_APP        := --profile app
P_QUALITY    := --profile quality
P_GOV        := --profile governance
P_OBS        := --profile observability
P_ML         := --profile ml
PYTHON       ?= python
PRODUCER_RATE          ?= 200
CHAOS_SCENARIO         ?= broker_kill
BENCHMARK_RATE         ?= 1000
BENCHMARK_DURATION_SEC ?= 60

.DEFAULT_GOAL := help

## -- Lifecycle -------------------------------------------------------
.PHONY: up-core up-streaming up-app up-governance up-observability up-all down ps logs
up-core:          ## Kafka, Schema Registry, Postgres, MinIO, ClickHouse, Redis
	$(COMPOSE) $(P_CORE) up -d
up-streaming:     ## Flink cluster, Trino, Spark (requires core)
	$(COMPOSE) $(P_CORE) $(P_STREAM) up -d
up-app:           ## API, dashboard, feature store (requires core+streaming)
	$(COMPOSE) $(P_CORE) $(P_STREAM) $(P_APP) up -d --build
up-governance:    ## Airflow + data-quality service (requires core)
	$(COMPOSE) $(P_CORE) $(P_QUALITY) $(P_GOV) up -d --build
up-observability: ## Prometheus, Grafana, exporters, OTel collector
	$(COMPOSE) $(P_CORE) $(P_OBS) up -d
up-ml:            ## MLflow tracking server (requires core)
	$(COMPOSE) $(P_CORE) $(P_ML) up -d --build
up-all:           ## Everything (builds all images)
	$(COMPOSE) $(P_CORE) $(P_STREAM) $(P_APP) $(P_QUALITY) $(P_GOV) $(P_OBS) $(P_ML) up -d --build
down:
	$(COMPOSE) --profile '*' down
ps:
	$(COMPOSE) --profile '*' ps
logs:
	$(COMPOSE) logs -f --tail=200 $(svc)

## -- Bootstrap (topics, schemas, registries, Iceberg DDL) ---------------
.PHONY: bootstrap topics schemas seed iceberg-ddl
topics:           ## Create Kafka topics from contracts/topics.yaml
	$(PYTHON) scripts/bootstrap_topics.py
schemas:          ## Register Avro schemas v1, then evolve to v2 (compat demo)
	$(PYTHON) scripts/bootstrap_schemas.py
seed:             ## Seed device registry, lineage graph, quality baselines
	$(PYTHON) scripts/seed_registry.py
iceberg-ddl:      ## Create bronze/silver/gold Iceberg schemas + tables via Trino
	$(PYTHON) scripts/bootstrap_iceberg.py
bootstrap: topics schemas seed iceberg-ddl  ## Full platform bootstrap

## -- Run streaming jobs ------------------------------------------------
.PHONY: submit-flink run-spark
submit-flink:     ## Submit all Flink jobs (validate, enrichment, aggregations, CEP, Iceberg sink)
	$(PYTHON) scripts/submit_flink_jobs.py
run-spark:        ## Run Spark Structured Streaming comparison job
	$(COMPOSE) $(P_CORE) $(P_STREAM) exec spark-master /opt/spark/bin/spark-submit /opt/pulsestream/spark_jobs/streaming_transactions.py

## -- Demo / quality / ML / chaos / benchmarks ---------------------------
.PHONY: demo quality ml-train ml-backtest chaos benchmark api dashboard
demo:             ## Synthetic traffic generator (rate from PRODUCER_RATE)
	$(PYTHON) producers/run_all.py --rate $(PRODUCER_RATE)
quality:          ## One-shot data-quality suite over lakehouse + topics
	$(PYTHON) -m quality.run_suite
ml-train:         ## Train anomaly model from gold features, upload to MLflow
	$(PYTHON) -m models.train
ml-backtest:      ## Backtest detector on historical gold data
	$(PYTHON) -m models.backtest
chaos:            ## Run chaos scenario (CHAOS_SCENARIO=broker_kill|...)
	$(PYTHON) chaos/run_chaos.py --scenario $(CHAOS_SCENARIO)
benchmark:        ## Throughput/latency benchmark + report
	$(PYTHON) benchmarks/run_benchmark.py --rate $(BENCHMARK_RATE) --duration $(BENCHMARK_DURATION_SEC)
api:              ## FastAPI real-time API (host mode, needs .env)
	uvicorn api.main:app --host 0.0.0.0 --port 8002 --reload
dashboard:        ## React dashboard dev server
	cd dashboard && npm install && npm run dev

## -- Dev / CI -------------------------------------------------------------
.PHONY: test lint typecheck install-dev backup-db
install-dev:
	pip install -r requirements-dev.txt
test:             ## Unit + integration tests (Testcontainers where marked)
	$(PYTHON) -m pytest tests -m "not e2e" -q
lint:
	ruff check . && ruff format --check shared producers quality models api benchmarks chaos scripts tests
typecheck:
	mypy shared quality models api
backup-db:        ## pg_dump snapshot to backups/postgres-<ts>.sql.gz (needs core up)
	$(PYTHON) scripts/backup_postgres.py

## -- Help ------------------------------------------------------------------
.PHONY: help
help:             ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'
