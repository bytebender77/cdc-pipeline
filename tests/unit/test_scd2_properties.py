"""Random event streams: the history is always well formed and does not depend on batching."""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from builders import make_stg_row

from cdc_pipeline.timeutil import EPOCH_START, OPEN_END
from cdc_pipeline.transform.scd2 import DimSpec, apply_changes_in_memory, compute_scd2_changes

SPEC = DimSpec(
    "customers",
    "dim_customer_scd2",
    "customer_sk",
    "customer_id",
    ("name", "email", "city", "tier"),
)
LOADED = datetime(2026, 12, 9, 10, 15, tzinfo=UTC)
START = datetime(2026, 12, 1, tzinfo=UTC)
KEYS = range(1, 6)
State = dict[int, list[dict[str, Any]]]


def random_stream(rng: random.Random) -> list[dict[str, Any]]:
    """Events in the order Kafka would deliver them: LSNs rise per key, except for re-sends.

    Values come from small sets so that no-change updates happen, and the clock sometimes
    goes backwards.
    """
    events: list[dict[str, Any]] = []
    sent: dict[int, list[dict[str, Any]]] = {key: [] for key in KEYS}
    lsn, ts = 1000, START
    for offset in range(rng.randint(10, 60)):
        key = rng.choice(KEYS)
        if sent[key] and rng.random() < 0.15:
            event = {**rng.choice(sent[key]), "kafka_offset": offset}  # Debezium re-sent it
        else:
            lsn += rng.randint(1, 50)
            ts += timedelta(minutes=rng.randint(-5, 30))
            op = rng.choices("cudr", weights=[3, 5, 2, 1])[0]
            values = (
                {}
                if op == "d"
                else {"city": rng.choice(["Pune", "Delhi"]), "tier": rng.choice(["silver", "gold"])}
            )
            event = dict(make_stg_row("customers", op, key, lsn, ts, offset, **values))
            sent[key].append(event)
        events.append(event)
    return events


def apply_in_batches(events: list[dict[str, Any]], cuts: list[int]) -> State:
    state: State = {}
    bounds = [0, *cuts, len(events)]
    for number, (low, high) in enumerate(zip(bounds, bounds[1:], strict=False)):
        chunk = events[low:high]
        keys = {event["customer_id"] for event in chunk}
        current = [v for key in keys for v in state.get(key, []) if v["is_current"]]
        changes, _ = compute_scd2_changes(SPEC, chunk, current, f"batch{number}", LOADED)
        apply_changes_in_memory(state, changes, "customer_id")
    return state


def check_history(state: State) -> None:
    all_sks = [v["customer_sk"] for versions in state.values() for v in versions]
    assert len(all_sks) == len(set(all_sks))
    for key, versions in state.items():
        ordered = sorted(versions, key=lambda v: v["source_lsn"])
        assert [v["is_current"] for v in ordered] == [False] * (len(ordered) - 1) + [True], key
        assert ordered[-1]["valid_to"] == OPEN_END
        assert all(v["valid_to"] != OPEN_END for v in ordered[:-1])
        for version in ordered:
            assert version["valid_from"] <= version["valid_to"], (key, version)
        for before, after in zip(ordered, ordered[1:], strict=False):
            assert before["valid_to"] == after["valid_from"], (key, before, after)
            assert before["closed_batch_id"] is not None
        assert ordered[-1]["closed_batch_id"] is None
        assert ordered[0]["valid_from"] >= EPOCH_START


def comparable(state: State) -> list[dict[str, Any]]:
    ignore = {"created_batch_id", "closed_batch_id", "loaded_at"}
    rows = [v for versions in state.values() for v in versions]
    return sorted(
        ({k: v for k, v in row.items() if k not in ignore} for row in rows),
        key=lambda row: row["customer_sk"],
    )


@pytest.mark.parametrize("seed", range(200))
def test_history_is_well_formed_and_independent_of_batching(seed: int) -> None:
    rng = random.Random(seed)
    events = random_stream(rng)
    cuts = sorted(rng.sample(range(1, len(events)), rng.randint(0, min(6, len(events) - 1))))

    at_once = apply_in_batches(events, [])
    split = apply_in_batches(events, cuts)

    check_history(at_once)
    check_history(split)
    assert comparable(split) == comparable(at_once)


def test_the_streams_exercise_every_case() -> None:
    """Guards the test itself: the random streams must reach each branch."""
    seen = {"r_first": 0, "delete": 0, "recreate": 0, "versions": 0}
    for seed in range(200):
        state = apply_in_batches(random_stream(random.Random(seed)), [])
        for versions in state.values():
            ordered = sorted(versions, key=lambda v: v["source_lsn"])
            seen["versions"] += len(ordered)
            seen["r_first"] += ordered[0]["valid_from"] == EPOCH_START
            seen["delete"] += any(v["is_deleted"] for v in ordered)
            seen["recreate"] += any(
                a["is_deleted"] and not b["is_deleted"]
                for a, b in zip(ordered, ordered[1:], strict=False)
            )
    assert all(count > 20 for count in seen.values()), seen
