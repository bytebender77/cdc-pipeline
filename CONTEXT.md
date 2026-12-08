# CONTEXT — cdc-pipeline (read this first)

## Goal
Portfolio project for Data Engineer / Data Platform Engineer interviews. Capture row changes from
PostgreSQL (`customers`, `products`, `orders`) with Debezium into Kafka, load them into a warehouse
in bounded batches orchestrated by Airflow, keep full history (SCD Type 2), and block bad data with
versioned YAML data contracts and quality gates.

## Pattern: write-audit-publish (WAP), one bounded batch at a time
`start_batch` (plan Kafka offset ranges) → `extract` (raw_cdc_events) → `validate` (contracts →
stg_* + quarantine_events) → `audit` (staging checks) → `publish` (one transaction: SCD2 dims, fact,
invariant checks) → `commit_offsets` (Kafka) → `build_marts`. Offsets are committed only after a
successful publish. Replays are harmless because every applied change is keyed by `source_lsn`.

## Stack (pinned — Phase 1 verifies; any change is logged in DECISIONS.md)
Python 3.11 · PostgreSQL `postgres:16.4` · Kafka `apache/kafka:3.8.0` (KRaft, single node) ·
Debezium `quay.io/debezium/connect:2.7.3.Final` (pgoutput) · Airflow `apache/airflow:3.0.6-python3.11`
· duckdb 1.1.3 · confluent-kafka 2.6.1 · PyYAML 6.0.2 · psycopg[binary] 3.2.3 ·
google-cloud-bigquery 3.27.0 · pytest 8.3.4 · ruff 0.8.4 · mypy 1.13.0.
Local: everything via `docker compose`. Warehouse: DuckDB (dev/tests) or BigQuery (prod, batch load jobs).

## Repo structure (full tree with every file: docs/INTERFACES.md §1)
```
contracts/<entity>/v<N>.yaml   data contracts
dags/                          thin Airflow DAGs (BashOperator → `cdc` CLI)
debezium/  postgres/init/      connector config, source schema + roles
docker/airflow/Dockerfile      Airflow image + isolated /opt/cdc-venv
src/cdc_pipeline/              the package (CLI entrypoint: `cdc`)
tests/unit|integration|e2e     unit = pure; integration = DuckDB + FakeEventSource; e2e = docker stack
docs/                          DESIGN, INTERFACES, BUILD_PLAN, RUNBOOK, RESULTS
```

## Source of truth
- docs/DESIGN.md — why and how. docs/INTERFACES.md — exact names, signatures, DDL, env vars.
- docs/BUILD_PLAN.md — phases in order. DECISIONS.md — every deviation or new decision.
- If code and INTERFACES.md disagree, stop and record a decision before changing either.

## Coding rules
1. Type hints everywhere; `mypy --strict` on `src/` must pass. `ruff check` and `ruff format` clean.
2. Small modules (aim < 250 lines), pure functions where possible; I/O only in adapters/CLI.
3. Every change ships with tests. No phase is done with failing or skipped-by-accident tests.
4. No hardcoded secrets. Secrets come from env (`.env`, git-ignored); `.env.example` has placeholders.
5. All datetimes in Python are timezone-aware UTC. Never call `CURRENT_TIMESTAMP` in SQL; pass `now`.
6. Use names exactly as in INTERFACES.md (tables, columns, functions, files, env vars).
7. Log every decision or deviation in DECISIONS.md (date, decision, why, alternatives).
8. Never invent measured results. Numbers in docs/RESULTS.md come only from `cdc metrics` or
   commands actually run; otherwise write "not measured yet".
9. CLI: logs to stderr as JSON lines; stdout only for results (e.g. a batch id).

## Definition of done for a phase
- All files listed for the phase exist; signatures match INTERFACES.md.
- `make lint typecheck test` passes (unit + integration). e2e tests pass if the phase lists them.
- The phase's manual checks were run by the human and passed.
- Every "Done when" criterion in BUILD_PLAN.md is met; the project still starts with `make up`.
- DECISIONS.md updated; README "Status" line updated; one git commit per phase.
