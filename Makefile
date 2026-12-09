PY311 ?= $(shell command -v python3.11 || uv python find 3.11 2>/dev/null)
# Use the project venv when it exists, otherwise whatever `python` is on PATH (CI).
PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python)
CDC ?= $(if $(wildcard .venv/bin/cdc),.venv/bin/cdc,cdc)

# Targets that run the pipeline load this file (DECISIONS.md D-026). The shell sources it,
# because `include` would let make expand `$` inside values.
ENV_FILE ?= .env
ENV_PATH = $(if $(filter /%,$(ENV_FILE)),$(ENV_FILE),./$(ENV_FILE))
LOAD_ENV = set -a; . "$(ENV_PATH)"; set +a;
COMPOSE = ENV_FILE=$(ENV_PATH) docker compose --env-file $(ENV_FILE)
PSQL_USER ?= app
KAFKA_BIN = /opt/kafka/bin
# `make consume` stops after this many messages.
MAX ?= 5

.PHONY: venv install lint format typecheck test test-e2e check-env up down reset psql seed generate \
	register topics consume run-batch dag-check airflow-logs trigger

venv:
	$(if $(PY311),,$(error Python 3.11 not found. Install it, e.g. `uv python install 3.11`))
	$(PY311) -m venv .venv

install:
	$(PYTHON) -m pip install -r requirements-dev.txt
	$(PYTHON) -m pip install -e .

lint:
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

format:
	$(PYTHON) -m ruff format .
	$(PYTHON) -m ruff check --fix .

typecheck:
	$(PYTHON) -m mypy

test:
	$(PYTHON) -m pytest

test-e2e: check-env
	$(LOAD_ENV) $(PYTHON) -m pytest -m e2e

check-env:
	@test -f "$(ENV_PATH)" || { echo "$(ENV_FILE) not found. Run: cp .env.example .env, then set the passwords." >&2; exit 1; }

up: check-env
	$(COMPOSE) up -d --wait

down: check-env
	$(COMPOSE) down

# Deletes the database and Kafka volumes and the DuckDB file: the next `make up` starts from
# nothing. They go together because a new database restarts its change numbers (LSNs).
reset: check-env
	$(COMPOSE) down -v
	$(LOAD_ENV) db="$${DUCKDB_PATH:-data/warehouse.duckdb}"; rm -f "$$db" "$$db.wal"

psql: check-env
	$(COMPOSE) exec postgres psql -U $(PSQL_USER) -d shop $(ARGS)

seed: check-env
	$(LOAD_ENV) $(CDC) seed $(ARGS)

generate: check-env
	$(LOAD_ENV) $(CDC) generate $(ARGS)

register: check-env
	$(LOAD_ENV) $(CDC) connector register

topics: check-env
	$(COMPOSE) exec kafka $(KAFKA_BIN)/kafka-topics.sh --bootstrap-server localhost:9092 --list

consume: check-env
	$(if $(TOPIC),,$(error Usage: make consume TOPIC=cdc.public.customers))
	$(COMPOSE) exec kafka $(KAFKA_BIN)/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
		--topic $(TOPIC) --from-beginning --max-messages $(MAX) $(ARGS)

run-batch: check-env
	$(LOAD_ENV) $(CDC) run-batch $(ARGS)

# Airflow runs in the compose stack; these look at it. `make airflow-logs ARGS=-f` follows.
dag-check: check-env
	$(COMPOSE) exec airflow airflow dags list-import-errors

airflow-logs: check-env
	$(COMPOSE) logs --tail 200 $(ARGS) airflow

trigger: check-env
	$(COMPOSE) exec airflow airflow dags trigger cdc_load
