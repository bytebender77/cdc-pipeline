"""The parsed form of a contract file (docs/INTERFACES.md §4.6)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

from cdc_pipeline.types import Entity

ColumnType = Literal["integer", "string", "decimal", "timestamp", "boolean"]
CheckKind = Literal["regex", "allowed_values", "min", "max", "max_length", "not_in_future"]
ContractStatus = Literal["draft", "active", "deprecated"]


@dataclass(frozen=True)
class CheckSpec:
    kind: CheckKind
    # regex: str; allowed_values: tuple; min/max: Decimal; max_length: int;
    # not_in_future: int (tolerance in seconds)
    value: Any


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    type: ColumnType
    nullable: bool
    description: str
    checks: tuple[CheckSpec, ...]


@dataclass(frozen=True)
class QualitySpec:
    max_quarantine_rate: float  # 0..1
    max_delete_ratio: float  # 0..1
    min_events_for_ratio_checks: int  # ratio gates pass below this many events


@dataclass(frozen=True)
class Scd2Spec:
    tracked_columns: tuple[str, ...]


@dataclass(frozen=True)
class Contract:
    contract_version: int
    entity: Entity
    status: ContractStatus
    owner: str
    description: str
    source_table: str  # "public.customers"
    primary_key: str
    columns: tuple[ColumnSpec, ...]
    ignored_columns: tuple[str, ...]
    quality: QualitySpec
    scd2: Scd2Spec | None  # required for customers/products, forbidden for orders

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(column.name for column in self.columns)

    def column(self, name: str) -> ColumnSpec:
        for column in self.columns:
            if column.name == name:
                return column
        raise KeyError(name)
