SHELL := /bin/bash
PY := .venv/bin/python
DC := docker compose --profile lakehouse --profile streaming --profile ui
.DEFAULT_GOAL := help
.PHONY: help setup preflight start-core start start-ui provision health health-core contracts smoke-kafka smoke-lake smoke-astra smoke verify versions ps logs stop
help:
	@echo "make setup       - create .env (if absent) and Python venv"
	@echo "make preflight   - verify Docker resources/config/contracts"
	@echo "make start-core  - Kafka + Schema Registry only"
	@echo "make start       - core + RustFS + Iceberg + Trino + Flink"
	@echo "make start-ui    - optional Kafka UI"
	@echo "make provision   - create/check topics + register M0 contracts"
	@echo "make health      - all service health checks"
	@echo "make smoke       - transactional Kafka + restart + Iceberg/Trino persistence"
	@echo "make smoke-astra - opt-in real Astra DB read/write test"
	@echo "make verify      - full T30 evidence; requires Astra configuration"
	@echo "make stop        - stop containers, KEEP persistent data"
setup:
	@test -e .env || cp .env.example .env
	python3 -m venv .venv
	$(PY) -m pip install -r requirements-m1.txt
preflight:
	$(PY) scripts/m1.py preflight
contracts:
	$(PY) scripts/m1.py contracts
start-core:
	docker compose up -d kafka schema-registry
	$(PY) scripts/m1.py health-core
	$(PY) scripts/m1.py provision
start:
	$(DC) up -d --build kafka schema-registry minio minio-init iceberg-rest trino flink-jobmanager flink-taskmanager
	$(PY) scripts/m1.py health
	$(PY) scripts/m1.py provision
start-ui:
	$(DC) up -d kafka-ui
provision:
	$(PY) scripts/m1.py provision
health:
	$(PY) scripts/m1.py health
health-core:
	$(PY) scripts/m1.py health-core
smoke-kafka:
	$(PY) scripts/m1.py kafka-smoke
smoke-lake:
	$(PY) scripts/m1.py lake-smoke
smoke-astra:
	$(PY) scripts/m1.py astra-smoke
smoke:
	$(PY) scripts/m1.py kafka-smoke
	$(PY) scripts/m1.py lake-smoke
verify:
	$(PY) scripts/m1.py verify
versions:
	$(PY) scripts/m1.py versions
ps:
	$(DC) ps -a
logs:
	$(DC) logs --tail=100
stop:
	$(DC) down
