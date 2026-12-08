"""YAML → Contract, with the rules of docs/DESIGN.md §7.2 and §7.3."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from decimal import Decimal
from pathlib import Path
from typing import Any, get_args

import yaml

from cdc_pipeline.contracts.models import (
    CheckKind,
    CheckSpec,
    ColumnSpec,
    ColumnType,
    Contract,
    ContractStatus,
    QualitySpec,
    Scd2Spec,
)
from cdc_pipeline.errors import ContractError
from cdc_pipeline.types import ENTITIES, Entity

_REQUIRED = (
    "contract_version",
    "entity",
    "status",
    "owner",
    "description",
    "source_table",
    "primary_key",
    "columns",
    "quality",
)
_OPTIONAL = ("ignored_columns", "scd2")
_CHECK_TYPES: dict[CheckKind, tuple[ColumnType, ...]] = {
    "regex": ("string",),
    "allowed_values": ("string", "integer"),
    "min": ("integer", "decimal"),
    "max": ("integer", "decimal"),
    "max_length": ("string",),
    "not_in_future": ("timestamp",),
}
_COLUMN_NAME = re.compile(r"[a-z][a-z0-9_]*")
_FILE_NAME = re.compile(r"v([1-9][0-9]*)\.yaml")


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ContractError(message)


def _mapping(
    value: Any, where: str, required: Iterable[str], optional: Iterable[str] = ()
) -> Mapping[str, Any]:
    _require(isinstance(value, dict), f"{where} must be a mapping")
    missing = [key for key in required if key not in value]
    _require(not missing, f"{where}: missing key(s): {', '.join(missing)}")
    known = {*required, *optional}
    unknown = [str(key) for key in value if key not in known]
    _require(not unknown, f"{where}: unknown key(s): {', '.join(unknown)}")
    return dict(value)


def _list(value: Any, where: str) -> list[Any]:
    _require(isinstance(value, list), f"{where} must be a list")
    return list(value)


def _text(value: Any, where: str) -> str:
    _require(isinstance(value, str) and bool(value.strip()), f"{where} must be a non-empty string")
    return str(value)


def _names(value: Any, where: str) -> tuple[str, ...]:
    names = tuple(_text(item, f"{where} entry") for item in _list(value, where))
    _require(len(set(names)) == len(names), f"{where} has duplicates")
    return names


def _is_int(value: Any, minimum: int) -> bool:
    return type(value) is int and value >= minimum


def _ratio(value: Any, where: str) -> float:
    _require(type(value) in (int, float) and 0 <= value <= 1, f"{where} must be between 0 and 1")
    return float(value)


def _check_value(kind: CheckKind, value: Any, column_type: ColumnType, where: str) -> Any:
    if kind == "regex":
        pattern = _text(value, where)
        try:
            re.compile(pattern)
        except re.error as exc:
            raise ContractError(f"{where}: invalid regular expression: {exc}") from exc
        return pattern
    if kind == "allowed_values":
        wanted = str if column_type == "string" else int
        items = _list(value, where)
        _require(
            bool(items) and all(type(item) is wanted for item in items),
            f"{where} must be a non-empty list of {column_type} values",
        )
        return tuple(items)
    if kind in ("min", "max"):
        _require(type(value) in (int, float), f"{where} must be a number")
        number = Decimal(str(value))  # str() first, so the YAML float 0.01 stays exact
        _require(number.is_finite(), f"{where} must be a finite number")
        return number
    if kind == "max_length":
        _require(_is_int(value, 1), f"{where} must be a positive integer")
        return value
    spec = _mapping(value, where, ("tolerance_seconds",))
    seconds = spec["tolerance_seconds"]
    _require(_is_int(seconds, 0), f"{where}.tolerance_seconds must be an integer of 0 or more")
    return seconds


def _check(item: Any, column_type: ColumnType, where: str) -> CheckSpec:
    _require(isinstance(item, dict) and len(item) == 1, f"{where}: each check is one `name: value`")
    [(name, value)] = item.items()
    kind = next((known for known in get_args(CheckKind) if name == known), None)
    if kind is None:
        raise ContractError(f"{where}: unknown check {name!r}")
    _require(
        column_type in _CHECK_TYPES[kind],
        f"{where}: check {kind} does not apply to type {column_type}",
    )
    return CheckSpec(kind, _check_value(kind, value, column_type, f"{where}.{kind}"))


def _column(item: Any, index: int) -> ColumnSpec:
    raw = _mapping(
        item, f"columns[{index}]", ("name", "type", "nullable"), ("description", "checks")
    )
    name = raw["name"]
    _require(
        isinstance(name, str) and _COLUMN_NAME.fullmatch(name) is not None,
        f"columns[{index}]: invalid column name {name!r}",
    )
    column_type = next((known for known in get_args(ColumnType) if raw["type"] == known), None)
    if column_type is None:
        raise ContractError(f"column {name}: unknown type {raw['type']!r}")
    _require(type(raw["nullable"]) is bool, f"column {name}: nullable must be true or false")
    description = raw.get("description", "")
    _require(isinstance(description, str), f"column {name}: description must be a string")
    checks = _list(raw.get("checks", []), f"column {name}: checks")
    return ColumnSpec(
        name=name,
        type=column_type,
        nullable=raw["nullable"],
        description=description,
        checks=tuple(_check(check, column_type, f"column {name}") for check in checks),
    )


def _quality(value: Any) -> QualitySpec:
    keys = ("max_quarantine_rate", "max_delete_ratio", "min_events_for_ratio_checks")
    raw = _mapping(value, "quality", keys)
    minimum = raw["min_events_for_ratio_checks"]
    _require(_is_int(minimum, 1), "quality.min_events_for_ratio_checks must be at least 1")
    return QualitySpec(
        max_quarantine_rate=_ratio(raw["max_quarantine_rate"], "quality.max_quarantine_rate"),
        max_delete_ratio=_ratio(raw["max_delete_ratio"], "quality.max_delete_ratio"),
        min_events_for_ratio_checks=minimum,
    )


def _scd2(
    data: Mapping[str, Any], entity: Entity, columns: tuple[str, ...], primary_key: str
) -> Scd2Spec | None:
    if entity == "orders":
        _require("scd2" not in data, "scd2 is not allowed for orders")
        return None
    _require("scd2" in data, f"scd2.tracked_columns is required for {entity}")
    raw = _mapping(data["scd2"], "scd2", ("tracked_columns",))
    tracked = _names(raw["tracked_columns"], "scd2.tracked_columns")
    _require(bool(tracked), "scd2.tracked_columns must not be empty")
    for name in tracked:
        _require(name in columns, f"scd2.tracked_columns: {name} is not a column")
        _require(
            name not in (primary_key, "updated_at"),
            f"scd2.tracked_columns must not contain {name}",
        )
    return Scd2Spec(tracked)


def _parse(data: Any, path: Path) -> Contract:
    top = _mapping(data, "contract", _REQUIRED, _OPTIONAL)
    named = _FILE_NAME.fullmatch(path.name)
    if named is None:
        raise ContractError("the file name must be v<N>.yaml")
    version = top["contract_version"]
    _require(_is_int(version, 1), "contract_version must be an integer of 1 or more")
    _require(
        version == int(named[1]), f"contract_version {version} does not match file {path.name}"
    )
    entity = next((known for known in ENTITIES if top["entity"] == known), None)
    if entity is None:
        raise ContractError(f"unknown entity {top['entity']!r}")
    _require(entity == path.parent.name, f"entity {entity} is in folder {path.parent.name!r}")
    status = next((known for known in get_args(ContractStatus) if top["status"] == known), None)
    if status is None:
        raise ContractError(f"unknown status {top['status']!r}")
    _require(top["source_table"] == f"public.{entity}", f"source_table must be public.{entity}")

    columns = tuple(_column(item, i) for i, item in enumerate(_list(top["columns"], "columns")))
    names = tuple(column.name for column in columns)
    _require(bool(names), "columns must not be empty")
    _require(len(set(names)) == len(names), "column names must be unique")
    by_name = {column.name: column for column in columns}
    primary_key = _text(top["primary_key"], "primary_key")
    key = by_name.get(primary_key)
    _require(
        key is not None and key.type == "integer" and not key.nullable,
        f"primary_key {primary_key} must be a non-nullable integer column",
    )
    updated_at = by_name.get("updated_at")
    _require(
        updated_at is not None and updated_at.type == "timestamp" and not updated_at.nullable,
        "a non-nullable timestamp column `updated_at` is required",
    )
    ignored = _names(top.get("ignored_columns", []), "ignored_columns")
    both = sorted(set(ignored) & set(names))
    _require(not both, f"columns both declared and ignored: {', '.join(both)}")

    return Contract(
        contract_version=version,
        entity=entity,
        status=status,
        owner=_text(top["owner"], "owner"),
        description=_text(top["description"], "description"),
        source_table=top["source_table"],
        primary_key=primary_key,
        columns=columns,
        ignored_columns=ignored,
        quality=_quality(top["quality"]),
        scd2=_scd2(top, entity, names, primary_key),
    )


def load_contract(path: Path) -> Contract:
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
        raise ContractError(f"{path}: cannot read: {exc}") from exc
    try:
        return _parse(data, path)
    except ContractError as exc:
        raise ContractError(f"{path}: {exc}") from None


class ContractRegistry:
    def __init__(self, contracts: Iterable[Contract]) -> None:
        by_entity: dict[Entity, list[Contract]] = {entity: [] for entity in ENTITIES}
        for contract in contracts:
            by_entity[contract.entity].append(contract)
        for entity, versions in by_entity.items():
            versions.sort(key=lambda contract: contract.contract_version)
            numbers = [contract.contract_version for contract in versions]
            _require(len(set(numbers)) == len(numbers), f"{entity}: duplicate contract_version")
            active = [c.contract_version for c in versions if c.status == "active"]
            _require(
                len(active) == 1,
                f"{entity}: needs exactly one active contract, found {len(active)} {active}",
            )
        self._versions = by_entity

    def active(self, entity: Entity) -> Contract:
        return next(c for c in self._versions[entity] if c.status == "active")

    def versions(self, entity: Entity) -> list[Contract]:
        return list(self._versions[entity])

    def active_versions(self) -> dict[str, int]:
        return {entity: self.active(entity).contract_version for entity in ENTITIES}


def load_registry(contracts_dir: Path) -> ContractRegistry:
    _require(contracts_dir.is_dir(), f"contracts directory not found: {contracts_dir}")
    return ContractRegistry(
        load_contract(path)
        for entity in ENTITIES
        for path in sorted((contracts_dir / entity).glob("*.yaml"))
    )
