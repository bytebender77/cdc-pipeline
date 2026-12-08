"""Traffic and seeding against a fake connection that records SQL; no database."""

from __future__ import annotations

import json
import random
import re
from collections import Counter
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from cdc_pipeline.generator import traffic
from cdc_pipeline.generator.bad_data import BAD_KINDS_BY_ENTITY
from cdc_pipeline.generator.seed import CATEGORIES, CITIES, TIERS, seed_database
from cdc_pipeline.generator.traffic import (
    OPERATION_WEIGHTS,
    TrafficConfig,
    append_manifest,
    choose_operation,
    run_traffic,
)

ROW = {
    "customer_id": 1,
    "product_id": 2,
    "order_id": 3,
    "name": "Asha Rao",
    "city": "Pune",
    "tier": "gold",
    "price": Decimal("10.00"),
    "status": "placed",
}


class FakeConnection:
    """Stands in for psycopg. Statements are grouped by the transaction they ran in."""

    def __init__(self, rows: int = 25, filtered_rows: int | None = None) -> None:
        self.rows = rows  # what count(*) and id listings report
        self.filtered_rows = rows if filtered_rows is None else filtered_rows  # with WHERE
        self.status = "placed"
        self.transactions: list[list[tuple[str, list[Any]]]] = []
        self._next_id = 100
        self._query = ""

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.transactions.append([])
        yield

    @contextmanager
    def cursor(self) -> Iterator[FakeConnection]:
        yield self

    def execute(self, query: str, params: Sequence[Any] | None = None) -> None:
        self._query = query
        self.transactions[-1].append((query, list(params or [])))

    def fetchone(self) -> tuple[Any, ...]:
        if self._query.startswith("INSERT"):
            self._next_id += 1
            return (self._next_id,)
        if self._query.startswith("SELECT count(*)"):
            return (self.filtered_rows if " WHERE " in self._query else self.rows,)
        columns = self._query.removeprefix("SELECT ").split(" FROM ")[0].split(", ")
        return tuple(self.status if c == "status" else ROW[c] for c in columns)

    def fetchall(self) -> list[tuple[int]]:
        return [(n,) for n in range(1, self.rows + 1)]

    @property
    def statements(self) -> list[tuple[str, list[Any]]]:
        return [statement for group in self.transactions for statement in group]

    def writes(self, prefix: str) -> list[tuple[str, list[Any]]]:
        return [s for s in self.statements if s[0].startswith(prefix)]


class FakeClock:
    """Time only passes when the code under test sleeps."""

    def __init__(self) -> None:
        self.now = datetime(2026, 12, 9, 10, 0, 0, tzinfo=UTC)
        self.sleeps: list[float] = []

    def __call__(self) -> datetime:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += timedelta(seconds=seconds)


def run(conn: FakeConnection, tmp_path: Path, **options: Any) -> tuple[Any, FakeClock]:
    clock = FakeClock()
    options.setdefault("seed", 1)
    config = TrafficConfig(manifest_path=tmp_path / "data" / "manifest.jsonl", **options)
    summary = run_traffic(conn, config, now_fn=clock, sleep_fn=clock.sleep)  # type: ignore[arg-type]
    return summary, clock


def manifest(tmp_path: Path) -> list[dict[str, Any]]:
    path = tmp_path / "data" / "manifest.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def force(monkeypatch: pytest.MonkeyPatch, kind: str) -> None:
    monkeypatch.setattr(traffic, "choose_operation", lambda rng: kind)


def test_weights_match_interfaces() -> None:
    assert OPERATION_WEIGHTS == {
        "insert_order": 40,
        "update_order_status": 25,
        "insert_customer": 10,
        "update_customer": 10,
        "update_product": 5,
        "insert_product": 5,
        "delete_order": 3,
        "delete_customer": 2,
    }


def test_choose_operation_follows_the_weights() -> None:
    rng = random.Random(1)
    draws = 10_000
    counts = Counter(choose_operation(rng) for _ in range(draws))
    total = sum(OPERATION_WEIGHTS.values())
    for kind, weight in OPERATION_WEIGHTS.items():
        assert counts[kind] / draws == pytest.approx(weight / total, abs=0.02), kind


def test_append_manifest_writes_json_lines(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "manifest.jsonl"
    entry = {
        "ts": "2026-12-09T10:00:00.000000Z",
        "entity": "orders",
        "pk": 7,
        "op": "c",
        "kind": "bad_status",
    }
    append_manifest(path, entry)
    append_manifest(path, {**entry, "pk": 8})
    lines = [json.loads(line) for line in path.read_text().splitlines()]
    assert lines == [entry, {**entry, "pk": 8}]
    assert set(lines[0]) == {"ts", "entity", "pk", "op", "kind"}


def test_pacing_sleeps_one_over_rate_until_the_duration_ends(tmp_path: Path) -> None:
    conn = FakeConnection()
    summary, clock = run(conn, tmp_path, rate_per_second=4.0, duration_seconds=5)
    assert clock.sleeps == [0.25] * 20
    assert sum(summary.ops.values()) == 20
    assert len(conn.transactions) == 20  # one transaction per operation
    assert summary.finished_at - summary.started_at == timedelta(seconds=5)
    assert summary.bad == {}
    assert manifest(tmp_path) == []


def test_pacing_subtracts_the_time_the_operation_took(tmp_path: Path) -> None:
    clock = FakeClock()

    class SlowConnection(FakeConnection):
        seconds = 0.1

        @contextmanager
        def transaction(self) -> Iterator[None]:
            with super().transaction():
                yield
            clock.now += timedelta(seconds=self.seconds)

    conn = SlowConnection()
    config = TrafficConfig(rate_per_second=4.0, duration_seconds=2, manifest_path=tmp_path / "m")
    run_traffic(conn, config, now_fn=clock, sleep_fn=clock.sleep)  # type: ignore[arg-type]
    assert clock.sleeps == pytest.approx([0.15] * 8)

    clock.sleeps.clear()
    conn.seconds = 0.4  # slower than the 0.25 s slot: never sleep a negative time
    run_traffic(conn, config, now_fn=clock, sleep_fn=clock.sleep)  # type: ignore[arg-type]
    assert set(clock.sleeps) == {0.0}


def test_burst_is_ten_times_the_rate(tmp_path: Path) -> None:
    summary, clock = run(
        FakeConnection(), tmp_path, rate_per_second=5.0, duration_seconds=2, scenario="burst"
    )
    assert set(clock.sleeps) == {0.02}
    assert sum(summary.ops.values()) == 100


def test_bad_data_is_recorded_in_the_manifest(tmp_path: Path) -> None:
    summary, _ = run(
        FakeConnection(), tmp_path, rate_per_second=50.0, duration_seconds=4, bad_data_rate=1.0
    )
    lines = manifest(tmp_path)
    writes = sum(n for op, n in summary.ops.items() if not op.startswith("delete"))
    assert len(lines) == sum(summary.bad.values()) == writes
    for line in lines:
        assert line["kind"] in BAD_KINDS_BY_ENTITY[line["entity"]]
        assert line["op"] in {"c", "u"}
        assert isinstance(line["pk"], int)
        assert line["ts"].endswith("Z")


@pytest.mark.parametrize(
    ("kind", "rows", "performed"),
    [
        ("update_customer", 0, "insert_customer"),
        ("update_product", 0, "insert_product"),
        ("update_order_status", 25, "insert_order"),
        ("delete_order", 25, "insert_order"),
        ("delete_customer", 25, "insert_customer"),
        ("insert_order", 0, "insert_customer"),
    ],
)
def test_without_a_candidate_the_matching_insert_runs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, kind: str, rows: int, performed: str
) -> None:
    force(monkeypatch, kind)
    conn = FakeConnection(rows=rows, filtered_rows=0)
    summary, _ = run(conn, tmp_path, rate_per_second=1.0, duration_seconds=1)
    assert summary.ops == {performed: 1}
    assert conn.writes("INSERT")
    assert not conn.writes("UPDATE") and not conn.writes("DELETE")


@pytest.mark.parametrize(
    ("status", "allowed"), [("placed", {"paid", "cancelled"}), ("paid", {"shipped"})]
)
def test_order_status_only_moves_forward(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, status: str, allowed: set[str]
) -> None:
    force(monkeypatch, "update_order_status")
    conn = FakeConnection()
    conn.status = status
    run(conn, tmp_path, rate_per_second=50.0, duration_seconds=1)
    assert {params[0] for _, params in conn.writes("UPDATE orders")} == allowed


def test_update_customer_changes_one_column_to_a_new_value(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    force(monkeypatch, "update_customer")
    conn = FakeConnection()
    run(conn, tmp_path, rate_per_second=60.0, duration_seconds=1)
    seen = set()
    for query, params in conn.writes("UPDATE customers"):
        column = re.findall(r"(\w+) = %s", query)[0]
        assert query.count("%s") == 2  # one column and the key
        assert params[0] != ROW.get(column)
        seen.add(column)
    assert seen == {"city", "tier", "email"}


def test_update_product_moves_the_price_by_1_to_20_percent(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    force(monkeypatch, "update_product")
    conn = FakeConnection()
    run(conn, tmp_path, rate_per_second=60.0, duration_seconds=1)
    changes = {abs(params[0] - ROW["price"]) for _, params in conn.writes("UPDATE products")}
    assert min(changes) >= Decimal("0.10") and max(changes) <= Decimal("2.00")


def test_mass_delete_removes_60_percent_in_one_transaction(tmp_path: Path) -> None:
    conn = FakeConnection(rows=10)
    summary, _ = run(conn, tmp_path, duration_seconds=0, scenario="mass_delete")
    assert summary.ops == {"mass_delete_order": 6}
    assert len(conn.transactions) == 1
    [(_, [victims])] = conn.writes("DELETE")
    assert len(set(victims)) == 6


def test_schema_drift_adds_the_column_then_updates_20_customers(tmp_path: Path) -> None:
    conn = FakeConnection()
    summary, _ = run(conn, tmp_path, duration_seconds=0, scenario="schema_drift")
    assert conn.statements[0][0] == (
        "ALTER TABLE customers ADD COLUMN IF NOT EXISTS loyalty_points INTEGER"
    )
    updates = conn.writes("UPDATE customers SET loyalty_points = %s")
    assert len({params[1] for _, params in updates}) == 20
    assert summary.ops == {"schema_drift_update": 20}


def test_orphans_use_customer_ids_that_do_not_exist(tmp_path: Path) -> None:
    conn = FakeConnection()
    summary, _ = run(conn, tmp_path, duration_seconds=0, scenario="orphans")
    customer_ids = [params[0] for _, params in conn.writes("INSERT INTO orders")]
    assert customer_ids == [900_000_000 + n for n in range(1, 21)]
    assert summary.bad == {"orphan_order": 20}
    assert [(line["kind"], line["op"]) for line in manifest(tmp_path)] == [
        ("orphan_order", "c")
    ] * 20


def test_steady_traffic_continues_after_a_scenario(tmp_path: Path) -> None:
    summary, clock = run(
        FakeConnection(), tmp_path, rate_per_second=2.0, duration_seconds=3, scenario="orphans"
    )
    assert len(clock.sleeps) == 6
    assert sum(summary.ops.values()) == 26


@pytest.mark.parametrize(
    "options",
    [
        {"rate_per_second": 0.0},
        {"duration_seconds": -1},
        {"bad_data_rate": 1.5},
        {"scenario": "chaos"},
    ],
)
def test_invalid_config_raises(tmp_path: Path, options: dict[str, Any]) -> None:
    conn = FakeConnection()
    with pytest.raises(ValueError):
        run(conn, tmp_path, **options)
    assert conn.transactions == []


def seeded(seed: int, rows: int = 25) -> FakeConnection:
    conn = FakeConnection(rows=rows)
    counts = seed_database(conn, 30, 20, 40, random.Random(seed))  # type: ignore[arg-type]
    assert counts == {"customers": 30, "products": 20, "orders": 40}
    return conn


def test_seed_is_deterministic_and_atomic() -> None:
    first, again, other = seeded(42), seeded(42), seeded(43)
    assert first.statements == again.statements
    assert first.statements != other.statements
    assert len(first.transactions) == 1


def test_seed_writes_only_valid_rows() -> None:
    conn = seeded(42)
    for number, (_, (name, email, city, tier)) in enumerate(conn.writes("INSERT INTO customers")):
        first, last = name.lower().split(" ")
        assert re.fullmatch(rf"{first}\.{last}\d+@example\.com", email), number
        assert city in CITIES and tier in TIERS
    assert len(CITIES) == len(set(CITIES)) == 10
    for _, (_, category, price) in conn.writes("INSERT INTO products"):
        assert category in CATEGORIES
        assert Decimal("1.00") <= price <= Decimal("500.00")
    for _, (customer_id, product_id, quantity, status) in conn.writes("INSERT INTO orders"):
        assert 1 <= customer_id <= 25 and 1 <= product_id <= 25
        assert 1 <= quantity <= 5 and status == "placed"


def test_seed_orders_need_a_customer_and_a_product() -> None:
    with pytest.raises(ValueError, match="customer"):
        seed_database(FakeConnection(rows=0), 0, 0, 5, random.Random(1))  # type: ignore[arg-type]
