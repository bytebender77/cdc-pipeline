PY311 ?= $(shell command -v python3.11 || uv python find 3.11 2>/dev/null)
# Use the project venv when it exists, otherwise whatever `python` is on PATH (CI).
PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python)

.PHONY: venv install lint format typecheck test test-e2e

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

test-e2e:
	$(PYTHON) -m pytest -m e2e
