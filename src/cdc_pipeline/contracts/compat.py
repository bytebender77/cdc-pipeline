"""Schema evolution rules between contract versions (docs/DESIGN.md §7.6)."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any, Literal

from cdc_pipeline.contracts.loader import ContractRegistry
from cdc_pipeline.contracts.models import CheckKind, ColumnSpec, Contract
from cdc_pipeline.types import ENTITIES, Entity
from cdc_pipeline.warehouse.schema import CONTRACT_TO_LOGICAL, STAGING_TABLES, TABLES

_DIMENSION_TABLES: dict[Entity, str] = {
    "customers": "dim_customer_scd2",
    "products": "dim_product_scd2",
}


@dataclass(frozen=True)
class CompatIssue:
    entity: str
    from_version: int | None
    to_version: int
    severity: Literal["ERROR", "WARNING"]
    message: str


def _tightened(old: ColumnSpec, new: ColumnSpec) -> Iterator[CheckKind]:
    """Check kinds under which a value the old column accepted may now be rejected."""

    def values(column: ColumnSpec, kind: CheckKind) -> list[Any]:
        return [check.value for check in column.checks if check.kind == kind]

    for kind in dict.fromkeys(check.kind for check in new.checks):
        before, after = values(old, kind), values(new, kind)
        if not before:
            yield kind
        elif kind == "min":
            if max(after) > max(before):
                yield kind
        elif kind in ("max", "max_length", "not_in_future"):
            if min(after) < min(before):
                yield kind
        elif kind == "allowed_values":
            allowed = [set.intersection(*map(set, lists)) for lists in (before, after)]
            if allowed[0] - allowed[1]:
                yield kind
        elif set(after) - set(before):  # regex: a new pattern cannot be proven looser
            yield kind


def check_compatibility(old: Contract, new: Contract) -> list[CompatIssue]:
    issues: list[CompatIssue] = []

    def add(severity: Literal["ERROR", "WARNING"], message: str) -> None:
        issues.append(
            CompatIssue(new.entity, old.contract_version, new.contract_version, severity, message)
        )

    if old.entity != new.entity:
        add("ERROR", f"entity changed from {old.entity} to {new.entity}")
    if old.primary_key != new.primary_key:
        add("ERROR", f"primary_key changed from {old.primary_key} to {new.primary_key}")
    for column in old.columns:
        if column.name not in new.column_names:
            add("ERROR", f"column removed: {column.name}")
            continue
        replacement = new.column(column.name)
        if replacement.type != column.type:
            add("ERROR", f"column {column.name}: type {column.type} -> {replacement.type}")
            continue
        if column.nullable and not replacement.nullable:
            add("WARNING", f"column {column.name} is now required")
        for kind in _tightened(column, replacement):
            add("WARNING", f"column {column.name}: check {kind} tightened")
    for column in new.columns:
        if column.name not in old.column_names and not column.nullable:
            add("ERROR", f"new column {column.name} must be nullable")
    return issues


def _warehouse_issues(contract: Contract) -> Iterator[str]:
    """The active contract must fit the tables that will receive its records."""
    staging = TABLES[STAGING_TABLES[contract.entity]]
    types = {column.name: column.type for column in staging.columns}
    for column in contract.columns:
        wanted = CONTRACT_TO_LOGICAL[column.type]
        if column.name not in types:
            yield f"column {column.name} is missing from {staging.name}"
        elif types[column.name] != wanted:
            yield f"column {column.name}: {staging.name} has {types[column.name]}, not {wanted}"
    if contract.scd2 is not None:
        dimension = TABLES[_DIMENSION_TABLES[contract.entity]]
        for name in contract.scd2.tracked_columns:
            if name not in dimension.column_names:
                yield f"tracked column {name} is missing from {dimension.name}"


def check_registry(registry: ContractRegistry) -> list[CompatIssue]:
    issues: list[CompatIssue] = []
    for entity in ENTITIES:
        versions = registry.versions(entity)
        for old, new in zip(versions, versions[1:], strict=False):
            issues += check_compatibility(old, new)
        active = registry.active(entity)
        issues += [
            CompatIssue(entity, None, active.contract_version, "ERROR", message)
            for message in _warehouse_issues(active)
        ]
    return issues
