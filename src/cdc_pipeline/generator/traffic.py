"""Paced inserts, updates and deletes on the source database, with optional bad data.

Each operation is its own transaction. A manifest line records every row written with a
deliberately bad value, after that transaction commits.
"""

from __future__ import annotations

import json
import random
import time
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, get_args

from cdc_pipeline.generator.bad_data import BAD_KINDS_BY_ENTITY, make_bad_values
from cdc_pipeline.generator.seed import (
    CITIES,
    PRIMARY_KEYS,
    TIERS,
    insert_row,
    new_customer_values,
    new_email,
    new_order_values,
    new_product_values,
)
from cdc_pipeline.timeutil import isoformat_z, utc_now
from cdc_pipeline.types import Entity

if TYPE_CHECKING:
    import psycopg

Scenario = Literal["steady", "burst", "mass_delete", "schema_drift", "orphans"]
OperationKind = Literal[
    "insert_customer",
    "update_customer",
    "delete_customer",
    "insert_product",
    "update_product",
    "insert_order",
    "update_order_status",
    "delete_order",
]
OPERATION_WEIGHTS: dict[OperationKind, int] = {
    "insert_order": 40,
    "update_order_status": 25,
    "insert_customer": 10,
    "update_customer": 10,
    "update_product": 5,
    "insert_product": 5,
    "delete_order": 3,
    "delete_customer": 2,
}
_NEXT_STATUS = {"placed": ("paid", "cancelled"), "paid": ("shipped",)}
_BURST_FACTOR = 10
_MASS_DELETE_SHARE = 0.6
_SCENARIO_ROWS = 20
_ORPHAN_CUSTOMER_BASE = 900_000_000


@dataclass(frozen=True)
class TrafficConfig:
    rate_per_second: float = 5.0
    duration_seconds: int = 60
    bad_data_rate: float = 0.0
    scenario: Scenario = "steady"
    seed: int | None = None
    manifest_path: Path = Path("data/generator_manifest.jsonl")


@dataclass
class TrafficSummary:
    ops: dict[str, int]
    bad: dict[str, int]
    started_at: datetime
    finished_at: datetime


@dataclass(frozen=True)
class _Done:
    """What one transaction did. `bad` is the manifest kind, if the row is deliberately wrong."""

    operation: str
    entity: Entity
    pk: int
    op: Literal["c", "u", "d"]
    bad: str | None = None


def choose_operation(rng: random.Random) -> OperationKind:
    return rng.choices(list(OPERATION_WEIGHTS), weights=list(OPERATION_WEIGHTS.values()))[0]


def append_manifest(path: Path, entry: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(dict(entry)) + "\n")


class _Traffic:
    def __init__(
        self,
        conn: psycopg.Connection[Any],
        config: TrafficConfig,
        now_fn: Callable[[], datetime],
    ) -> None:
        self.conn = conn
        self.config = config
        self.now_fn = now_fn
        self.rng = random.Random(config.seed)
        self.ops: Counter[str] = Counter()
        self.bad: Counter[str] = Counter()

    def run(self, action: Callable[[psycopg.Cursor[Any]], _Done]) -> None:
        with self.conn.transaction(), self.conn.cursor() as cur:
            done = action(cur)
        self.ops[done.operation] += 1
        if done.bad is not None:
            self.bad[done.bad] += 1
            entry = {
                "ts": isoformat_z(self.now_fn()),
                "entity": done.entity,
                "pk": done.pk,
                "op": done.op,
                "kind": done.bad,
            }
            append_manifest(self.config.manifest_path, entry)

    def operate(self, kind: OperationKind) -> None:
        actions: dict[OperationKind, Callable[[psycopg.Cursor[Any]], _Done]] = {
            "insert_customer": self.insert_customer,
            "update_customer": self.update_customer,
            "delete_customer": self.delete_customer,
            "insert_product": self.insert_product,
            "update_product": self.update_product,
            "insert_order": self.insert_order,
            "update_order_status": self.update_order_status,
            "delete_order": self.delete_order,
        }
        self.run(actions[kind])

    # Operations. Without a candidate row, each one performs the matching insert instead.

    def insert_customer(self, cur: psycopg.Cursor[Any]) -> _Done:
        return self._insert(cur, "customers", new_customer_values(self.rng), "insert_customer")

    def insert_product(self, cur: psycopg.Cursor[Any]) -> _Done:
        return self._insert(cur, "products", new_product_values(self.rng), "insert_product")

    def insert_order(self, cur: psycopg.Cursor[Any]) -> _Done:
        customer = self._pick(cur, "customers", "customer_id")
        if customer is None:
            return self.insert_customer(cur)
        product = self._pick(cur, "products", "product_id")
        if product is None:
            return self.insert_product(cur)
        values = new_order_values(self.rng, customer[0], product[0])
        return self._insert(cur, "orders", values, "insert_order")

    def update_customer(self, cur: psycopg.Cursor[Any]) -> _Done:
        row = self._pick(cur, "customers", "customer_id, name, city, tier")
        if row is None:
            return self.insert_customer(cur)
        pk, name, city, tier = row
        column = self.rng.choice(("city", "tier", "email"))
        if column == "city":
            value = self.rng.choice([c for c in CITIES if c != city])
        elif column == "tier":
            value = self.rng.choice([t for t in TIERS if t != tier])
        else:
            value = new_email(name or "customer", self.rng)
        return self._update(cur, "customers", pk, {column: value}, "update_customer")

    def update_product(self, cur: psycopg.Cursor[Any]) -> _Done:
        row = self._pick(cur, "products", "product_id, price", "WHERE price IS NOT NULL")
        if row is None:
            return self.insert_product(cur)
        pk, price = row
        percent = self.rng.randint(1, 20) * self.rng.choice((-1, 1))
        new_price = (price * (100 + percent) / 100).quantize(Decimal("0.01"), ROUND_HALF_UP)
        if price > 0:  # repeated changes must not drift outside the contract's range
            new_price = min(max(new_price, Decimal("0.01")), Decimal("100000.00"))
        return self._update(cur, "products", pk, {"price": new_price}, "update_product")

    def update_order_status(self, cur: psycopg.Cursor[Any]) -> _Done:
        row = self._pick(cur, "orders", "order_id, status", "WHERE status IN ('placed', 'paid')")
        if row is None:
            return self.insert_order(cur)
        pk, status = row
        changes = {"status": self.rng.choice(_NEXT_STATUS[status])}
        return self._update(cur, "orders", pk, changes, "update_order_status")

    def delete_order(self, cur: psycopg.Cursor[Any]) -> _Done:
        row = self._pick(cur, "orders", "order_id", "WHERE status = 'cancelled'")
        if row is None:
            return self.insert_order(cur)
        cur.execute("DELETE FROM orders WHERE order_id = %s", [row[0]])
        return _Done("delete_order", "orders", row[0], "d")

    def delete_customer(self, cur: psycopg.Cursor[Any]) -> _Done:
        no_orders = (
            "WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = customers.customer_id)"
        )
        row = self._pick(cur, "customers", "customer_id", no_orders)
        if row is None:
            return self.insert_customer(cur)
        cur.execute("DELETE FROM customers WHERE customer_id = %s", [row[0]])
        return _Done("delete_customer", "customers", row[0], "d")

    # Scenarios run once, before the steady traffic.

    def mass_delete(self) -> None:
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute("SELECT order_id FROM orders ORDER BY order_id")
            ids = [row[0] for row in cur.fetchall()]
            victims = self.rng.sample(ids, round(len(ids) * _MASS_DELETE_SHARE))
            cur.execute("DELETE FROM orders WHERE order_id = ANY(%s)", [victims])
        self.ops["mass_delete_order"] += len(victims)

    def schema_drift(self) -> None:
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute("ALTER TABLE customers ADD COLUMN IF NOT EXISTS loyalty_points INTEGER")
            cur.execute("SELECT customer_id FROM customers ORDER BY customer_id")
            ids = [row[0] for row in cur.fetchall()]
        for pk in self.rng.sample(ids, min(_SCENARIO_ROWS, len(ids))):
            changes = {"loyalty_points": self.rng.randint(0, 1000)}
            with self.conn.transaction(), self.conn.cursor() as cur:
                self._write_update(cur, "customers", pk, changes)
            self.ops["schema_drift_update"] += 1

    def orphans(self) -> None:
        for n in range(1, _SCENARIO_ROWS + 1):
            self.run(partial(self._insert_orphan, customer_id=_ORPHAN_CUSTOMER_BASE + n))

    def _insert_orphan(self, cur: psycopg.Cursor[Any], customer_id: int) -> _Done:
        product = self._pick(cur, "products", "product_id")
        if product is None:
            product_id = insert_row(cur, "products", new_product_values(self.rng))
        else:
            product_id = product[0]
        values = new_order_values(self.rng, customer_id, product_id)
        pk = insert_row(cur, "orders", values)
        return _Done("insert_order", "orders", pk, "c", "orphan_order")

    # Helpers.

    def _pick(self, cur: psycopg.Cursor[Any], entity: Entity, columns: str, where: str = "") -> Any:
        """A uniformly random row chosen with our rng (so a seed repeats), or None."""
        cur.execute(f"SELECT count(*) FROM {entity} {where}")
        found = cur.fetchone()
        count = found[0] if found else 0
        if count == 0:
            return None
        cur.execute(
            f"SELECT {columns} FROM {entity} {where} "
            f"ORDER BY {PRIMARY_KEYS[entity]} OFFSET %s LIMIT 1",
            [self.rng.randrange(count)],
        )
        return cur.fetchone()

    def _corruption(self, entity: Entity) -> tuple[str | None, dict[str, Any]]:
        if self.rng.random() >= self.config.bad_data_rate:
            return None, {}
        kind = self.rng.choice(BAD_KINDS_BY_ENTITY[entity])
        return kind, make_bad_values(entity, kind, self.rng, self.now_fn())

    def _insert(
        self, cur: psycopg.Cursor[Any], entity: Entity, values: dict[str, Any], operation: str
    ) -> _Done:
        kind, overrides = self._corruption(entity)
        pk = insert_row(cur, entity, {**values, **overrides})
        return _Done(operation, entity, pk, "c", kind)

    def _update(
        self,
        cur: psycopg.Cursor[Any],
        entity: Entity,
        pk: int,
        changes: dict[str, Any],
        operation: str,
    ) -> _Done:
        kind, overrides = self._corruption(entity)
        self._write_update(cur, entity, pk, {**changes, **overrides})
        return _Done(operation, entity, pk, "u", kind)

    def _write_update(
        self, cur: psycopg.Cursor[Any], entity: Entity, pk: int, changes: Mapping[str, Any]
    ) -> None:
        assignments = ", ".join(f"{column} = %s" for column in changes)
        cur.execute(
            f"UPDATE {entity} SET {assignments} WHERE {PRIMARY_KEYS[entity]} = %s",
            [*changes.values(), pk],
        )


def run_traffic(
    conn: psycopg.Connection[Any],
    config: TrafficConfig,
    now_fn: Callable[[], datetime] = utc_now,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> TrafficSummary:
    """Run the scenario, then weighted random operations until `duration_seconds` have passed."""
    if not config.rate_per_second > 0 or config.duration_seconds < 0:
        raise ValueError("rate_per_second must be > 0 and duration_seconds >= 0")
    if not 0 <= config.bad_data_rate <= 1:
        raise ValueError("bad_data_rate must be between 0 and 1")
    if config.scenario not in get_args(Scenario):
        raise ValueError(f"unknown scenario: {config.scenario!r}")

    traffic = _Traffic(conn, config, now_fn)
    started_at = now_fn()
    deadline = started_at + timedelta(seconds=config.duration_seconds)
    rate = config.rate_per_second * (_BURST_FACTOR if config.scenario == "burst" else 1)

    if config.scenario == "mass_delete":
        traffic.mass_delete()
    elif config.scenario == "schema_drift":
        traffic.schema_drift()
    elif config.scenario == "orphans":
        traffic.orphans()

    while (tick := now_fn()) < deadline:
        traffic.operate(choose_operation(traffic.rng))
        spent = (now_fn() - tick).total_seconds()
        sleep_fn(max(0.0, 1 / rate - spent))  # only the rest of this operation's time slot
    return TrafficSummary(dict(traffic.ops), dict(traffic.bad), started_at, now_fn())
