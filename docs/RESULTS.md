# Results

Every number here was produced by a command listed next to it, on the machine and date given, and
copied from its output. A cell that says **not measured yet** has not been measured: nothing in
this file is an estimate or a target.

**Read these as one laptop, one run each.** They show that the pipeline works and roughly how
fast; they are not benchmarks, and they say nothing about BigQuery (the adapter has not been run
against a real project, D-074).

## Machine and setup (all runs below)

| | |
|---|---|
| Date | 2026-12-09 (UTC) |
| Machine | Apple M1 Pro, 10 cores, 16 GiB RAM, macOS 26.6.2 |
| Docker | 29.4.3, Docker Desktop VM with 10 CPUs and 8.3 GB of memory |
| Stack | throwaway compose project (Postgres 16.4, Kafka 3.8.0 single node, Debezium 2.7.3, Airflow 3.0.6 with `cdc_load` every 5 minutes), DuckDB warehouse on the host |
| Seed | `cdc seed` defaults: 200 customers, 50 products, 500 orders |

Definitions: docs/DESIGN.md §17; percentiles use linear interpolation (D-083). Latency is from the
source database's commit of a change to the commit of the batch that loaded it, so it includes the
wait for the next 5-minute run.

## Steady traffic, no bad data

Traffic: `cdc generate --rate 5 --duration 300 --bad-rate 0 --seed 31` (1,471 operations), Airflow
unpaused and loading on its own schedule, then waited until Kafka had been fully consumed. Metrics
command, run right after the drain:

```bash
cdc metrics --since-hours 0.1713 --format markdown
```

| Metric | Value |
|---|---|
| End-to-end latency p50 | 163.3 s |
| End-to-end latency p95 | 294.8 s |
| End-to-end latency max | 310.2 s |
| Events measured for latency | 1,469 |
| Batch throughput p50 | 16.02 events/s |
| Sustained throughput | 2.385 events/s (1,471 events over the 10.3-minute window) |
| Quarantine rate | 0.14 % (2 of 1,471) |
| Batches | 3 COMMITTED, 1 EMPTY |

Notes. The latency is the 5-minute schedule at work: events wait for the next run, so p95 and max are
close to the schedule plus the run time. Only 3 batches carried data, so p50 and p95 rest on few
batches. The two quarantined events are updates of rows that an earlier bad-data run on the same
stack had left invalid in the source (an order with quantity 0, a customer without a name); the
generator updated them again, so their old bad values were sent again. `cdc reconcile` afterwards:
all three entities ok.

Step durations (p50): start_batch 49 ms, extract 178 ms, validate 309 ms, audit 54 ms, publish
337 ms, commit_offsets 11 ms.

## Recovery time per chaos scenario

Procedures: docs/RUNBOOK.md, "Chaos procedures". Script: `tests/e2e/test_chaos.py`, run with

```bash
make test-e2e   # or: pytest -m e2e tests/e2e/test_chaos.py -s
```

Each test ends with `cdc reconcile` (all three entities `ok: true`) and a check that no dimension
key has two current versions or an order appears twice; all four passed. The recovery time is
`cdc metrics --since-hours 2 --fault-cleared-at <T> --format json`, where T is when the test brought
the failed service back. **The batches in these tests are run by hand (`cdc run-batch`) with the DAG
paused, so the times are how fast recovery is once someone runs a batch, not how long the 5-minute
schedule would take.**

| Scenario | Recovery time | `cdc reconcile` afterwards |
|---|---|---|
| (a) Kafka stopped during extract (the batch stayed STARTED, was abandoned, and its events were read again) | 2.0 s | all ok |
| (b) Kafka Connect stopped for 300 s under traffic | 48.4 s | all ok |
| (c) Airflow container killed around `publish` | 2.4 s (see below) | all ok |
| (d) offset commit fails once after publish (Kafka stopped) | 1.5 s (see below) | all ok |

(b): the traffic generator was still running when Connect came back and the test waits for it
(plus 15 seconds) before settling, so part of the 48 s is waiting for the last events, not
recovery. How much was not measured separately.

(c) and (d): the fault left a PUBLISHED batch and there was nothing new in Kafka, so no batch *started*
after the fault was cleared. The time shown is when the batch that recovery rolled forward was
committed, counted from the moment the service came back. In (c) the kill landed while the batch was
already PUBLISHED, so recovery committed its offsets; the AUDITED outcome (batch abandoned and read
again) was not observed in this run, and where the kill lands is a race (D-090).

Not measured yet: recovery with the **scheduled** DAG instead of hand-run batches; the M1
freshness alert after a 20-minute Connect outage.

## Rebuild from raw events

Command, on the warehouse of the runs above (17 committed batches, dimensions, fact and mart dumped
with `cdc query` before and after, compared with `cmp`):

```bash
cdc rebuild-history --yes
```

Result: 8.4 s wall time; 9,831 changes applied, 10 no-change, 1 delete of an unknown key; the dump of
all four tables (7,193 rows) was **byte-identical** before and after; `cdc reconcile` ok for all
three entities.

## Earlier run with blocked batches (not steady state)

The first full-pipeline run (`tests/e2e/test_full_pipeline.py`: 300 s of traffic at `--bad-rate
0.01`, G8 overridden by hand after two batches were blocked) shows what a blocked line does to
latency; its metrics are **not** a steady-state measurement:

```
cdc metrics --since-hours 3 --format markdown
| End-to-end latency p50 | 743.8 s |
| End-to-end latency p95 | 877.7 s |
| End-to-end latency max | 892.5 s |
| Quarantine rate | 1.00 % |
| Batches: BLOCKED 2, COMMITTED 2 |
```

Both blocked batches were G8 (7 of 127 product events quarantined); the events waited about ten
minutes for the override. `cdc reconcile` afterwards: all ok, with 1, 6 and 13 keys excused as pending
quarantine for customers, products and orders.
