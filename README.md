# cdc-pipeline

Change data capture from PostgreSQL (`customers`, `products`, `orders`) through Debezium and Kafka
into a warehouse (DuckDB locally, BigQuery in production), loaded in bounded write-audit-publish
batches, with SCD Type 2 history, versioned data contracts and quality gates.

**Status:** Phase 1 of 12 built (package skeleton, config, shared types, CI). No data flows yet.

## Quickstart

Needs Python 3.11.

```bash
make venv
```

```bash
source .venv/bin/activate
```

```bash
make install
```

```bash
make lint typecheck test
```

```bash
cdc config show
```

`cdc` reads settings from environment variables; `.env.example` lists them all. It does not load
`.env` by itself.

## Documents

- [CONTEXT.md](CONTEXT.md): read first
- [docs/DESIGN.md](docs/DESIGN.md): architecture and reasoning
- [docs/INTERFACES.md](docs/INTERFACES.md): exact names, signatures, table DDL, environment variables
- [docs/BUILD_PLAN.md](docs/BUILD_PLAN.md): the 12 build phases
- [DECISIONS.md](DECISIONS.md): decision log
