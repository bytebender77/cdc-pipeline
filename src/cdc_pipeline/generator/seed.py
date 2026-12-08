"""Valid starting data for the source database, and the row builders traffic reuses.

Everything random comes from the `rng` passed in, so a seed reproduces the same rows.
"""

from __future__ import annotations

import random
from collections.abc import Mapping
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from cdc_pipeline.types import Entity

if TYPE_CHECKING:
    import psycopg

TIERS: tuple[str, ...] = ("bronze", "silver", "gold")
CATEGORIES: tuple[str, ...] = ("electronics", "books", "home", "toys", "grocery")
CITIES: tuple[str, ...] = (
    "Ahmedabad",
    "Bengaluru",
    "Chennai",
    "Delhi",
    "Hyderabad",
    "Jaipur",
    "Kolkata",
    "Lucknow",
    "Mumbai",
    "Pune",
)
_FIRST_NAMES = ("Aarav", "Diya", "Ishaan", "Kavya", "Meera", "Neel", "Priya", "Rohan", "Sara")
_LAST_NAMES = ("Bose", "Das", "Gupta", "Iyer", "Khan", "Mehta", "Nair", "Reddy", "Shah")
_PRODUCT_WORDS = ("Basic", "Classic", "Compact", "Deluxe", "Eco", "Mini", "Prime", "Smart")
PRIMARY_KEYS: dict[Entity, str] = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
}


def new_email(name: str, rng: random.Random) -> str:
    return f"{name.lower().replace(' ', '.')}{rng.randint(1, 999_999)}@example.com"


def new_customer_values(rng: random.Random) -> dict[str, Any]:
    name = f"{rng.choice(_FIRST_NAMES)} {rng.choice(_LAST_NAMES)}"
    return {
        "name": name,
        "email": new_email(name, rng),
        "city": rng.choice(CITIES),
        "tier": rng.choice(TIERS),
    }


def new_product_values(rng: random.Random) -> dict[str, Any]:
    category = rng.choice(CATEGORIES)
    return {
        "name": f"{rng.choice(_PRODUCT_WORDS)} {category} item {rng.randint(1, 9999)}",
        "category": category,
        "price": Decimal(rng.randint(100, 50_000)) / 100,  # 1.00 to 500.00
    }


def new_order_values(rng: random.Random, customer_id: int, product_id: int) -> dict[str, Any]:
    return {
        "customer_id": customer_id,
        "product_id": product_id,
        "quantity": rng.randint(1, 5),
        "status": "placed",
    }


def insert_row(cur: psycopg.Cursor[Any], entity: Entity, values: Mapping[str, Any]) -> int:
    """Insert one row and return its new primary key. Column names come from this package only."""
    columns = ", ".join(values)
    placeholders = ", ".join(["%s"] * len(values))
    cur.execute(
        f"INSERT INTO {entity} ({columns}) VALUES ({placeholders}) "
        f"RETURNING {PRIMARY_KEYS[entity]}",
        list(values.values()),
    )
    row = cur.fetchone()
    assert row is not None, "INSERT ... RETURNING always returns a row"
    return int(row[0])


def _all_ids(cur: psycopg.Cursor[Any], entity: Entity) -> list[int]:
    key = PRIMARY_KEYS[entity]
    cur.execute(f"SELECT {key} FROM {entity} ORDER BY {key}")
    return [int(row[0]) for row in cur.fetchall()]


def seed_database(
    conn: psycopg.Connection[Any],
    customers: int,
    products: int,
    orders: int,
    rng: random.Random,
) -> dict[str, int]:
    """Insert valid rows in one transaction. Orders may point at rows from earlier runs."""
    with conn.transaction(), conn.cursor() as cur:
        for _ in range(customers):
            insert_row(cur, "customers", new_customer_values(rng))
        for _ in range(products):
            insert_row(cur, "products", new_product_values(rng))
        if orders > 0:
            customer_ids = _all_ids(cur, "customers")
            product_ids = _all_ids(cur, "products")
            if not customer_ids or not product_ids:
                raise ValueError("orders need at least one customer and one product")
            for _ in range(orders):
                values = new_order_values(rng, rng.choice(customer_ids), rng.choice(product_ids))
                insert_row(cur, "orders", values)
    return {"customers": customers, "products": products, "orders": orders}
