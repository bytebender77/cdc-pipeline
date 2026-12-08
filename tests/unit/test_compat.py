from __future__ import annotations

import shutil
from collections.abc import Callable
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import pytest

from cdc_pipeline.cli import main
from cdc_pipeline.contracts import Contract, ContractRegistry
from cdc_pipeline.contracts.compat import CompatIssue, check_compatibility, check_registry
from cdc_pipeline.contracts.loader import load_contract
from cdc_pipeline.contracts.models import CheckSpec, ColumnSpec
from cdc_pipeline.warehouse import schema

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "contracts"


def pair(case: str) -> list[CompatIssue]:
    folder = FIXTURES / case / "customers"
    return check_compatibility(load_contract(folder / "v1.yaml"), load_contract(folder / "v2.yaml"))


@pytest.mark.parametrize(
    ("case", "message"),
    [
        ("compat_v2_removes_column", "column removed: city"),
        ("compat_v2_type_change", "column city: type string -> integer"),
        ("compat_v2_new_required", "new column phone must be nullable"),
    ],
)
def test_breaking_changes_are_errors(case: str, message: str) -> None:
    assert pair(case) == [CompatIssue("customers", 1, 2, "ERROR", message)]


def test_ignoring_a_new_column_is_clean() -> None:
    assert pair("compat_v2_ignored_column") == []


def with_column(contract: Contract, name: str, **changes: object) -> Contract:
    columns = tuple(
        replace(c, **changes) if c.name == name else c  # type: ignore[arg-type]
        for c in contract.columns
    )
    return replace(contract, columns=columns)


def severities(
    registry: ContractRegistry, edit: Callable[[Contract], Contract], entity: str = "customers"
) -> list[str]:
    old = registry.active(entity)  # type: ignore[arg-type]
    return [issue.severity for issue in check_compatibility(old, edit(old))]


@pytest.mark.parametrize(
    ("entity", "column", "checks", "expected"),
    [
        ("customers", "city", (CheckSpec("max_length", 50),), ["WARNING"]),
        ("customers", "city", (CheckSpec("max_length", 500),), []),
        ("customers", "city", (), []),
        ("customers", "tier", (CheckSpec("allowed_values", ("gold",)),), ["WARNING"]),
        (
            "customers",
            "tier",
            (CheckSpec("allowed_values", ("bronze", "silver", "gold", "vip")),),
            [],
        ),
        ("products", "price", (CheckSpec("min", Decimal("1")),), ["WARNING"]),
        ("products", "price", (CheckSpec("max", Decimal("10")),), ["WARNING"]),
        ("products", "price", (CheckSpec("min", Decimal("0")),), []),
        ("products", "name", (CheckSpec("regex", "[a-z]+"),), ["WARNING"]),
        ("products", "updated_at", (CheckSpec("not_in_future", 60),), ["WARNING"]),
        ("products", "updated_at", (CheckSpec("not_in_future", 600),), []),
    ],
)
def test_tightened_checks_warn(
    registry: ContractRegistry,
    entity: str,
    column: str,
    checks: tuple[CheckSpec, ...],
    expected: list[str],
) -> None:
    assert severities(registry, lambda c: with_column(c, column, checks=checks), entity) == expected


def test_nullability_and_new_columns(registry: ContractRegistry) -> None:
    assert severities(registry, lambda c: with_column(c, "city", nullable=False)) == ["WARNING"]
    assert severities(registry, lambda c: with_column(c, "tier", nullable=True)) == []
    extra = ColumnSpec("phone", "string", True, "", ())
    assert severities(registry, lambda c: replace(c, columns=(*c.columns, extra))) == []
    assert severities(registry, lambda c: replace(c, ignored_columns=("x",))) == []
    assert severities(registry, lambda c: replace(c, primary_key="name")) == ["ERROR"]


def test_real_registry_is_clean(registry: ContractRegistry) -> None:
    assert check_registry(registry) == []


@pytest.mark.parametrize(
    ("table", "edit", "message"),
    [
        ("stg_customers", None, "column city is missing from stg_customers"),
        ("stg_customers", "int", "column city: stg_customers has int, not string"),
        ("dim_customer_scd2", None, "tracked column city is missing from dim_customer_scd2"),
    ],
)
def test_registry_must_fit_the_tables(
    registry: ContractRegistry,
    monkeypatch: pytest.MonkeyPatch,
    table: str,
    edit: schema.LogicalType | None,
    message: str,
) -> None:
    original = schema.TABLES[table]
    columns = tuple(
        replace(c, type=edit) if c.name == "city" and edit else c
        for c in original.columns
        if edit or c.name != "city"
    )
    monkeypatch.setitem(schema.TABLES, table, replace(original, columns=columns))
    assert check_registry(registry) == [CompatIssue("customers", None, 1, "ERROR", message)]


def copy_contracts(tmp_path: Path) -> Path:
    return Path(shutil.copytree(ROOT / "contracts", tmp_path / "contracts"))


def add_v2(contracts: Path, edit: Callable[[str], str]) -> None:
    v1 = contracts / "customers" / "v1.yaml"
    text = v1.read_text()
    v1.write_text(text.replace("status: active", "status: deprecated"))
    v2 = text.replace("contract_version: 1", "contract_version: 2")
    (contracts / "customers" / "v2.yaml").write_text(edit(v2))


def test_cli_check_passes_on_the_real_contracts(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("CONTRACTS_DIR", raising=False)
    monkeypatch.chdir(ROOT)
    assert main(["contracts", "check"]) == 0
    assert capsys.readouterr().out == ""


def test_cli_check_fails_on_a_required_new_column(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    contracts = copy_contracts(tmp_path)
    column = "  - name: phone\n    type: string\n    nullable: false\n\nignored_columns:"
    add_v2(contracts, lambda text: text.replace("\nignored_columns:", column))
    assert main(["contracts", "check", "--dir", str(contracts)]) == 2
    assert capsys.readouterr().out.splitlines() == [
        "ERROR customers v1->v2: new column phone must be nullable",
        "ERROR customers v2: column phone is missing from stg_customers",
    ]


def test_cli_check_warnings_do_not_fail(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    contracts = copy_contracts(tmp_path)
    add_v2(contracts, lambda text: text.replace("max_length: 100", "max_length: 80"))
    assert main(["contracts", "check", "--dir", str(contracts)]) == 0
    assert capsys.readouterr().out.startswith("WARNING customers v1->v2: column city")


def test_cli_check_reports_a_broken_file(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["contracts", "check", "--dir", str(FIXTURES / "bad_two_active")]) == 2
    assert "exactly one active" in capsys.readouterr().err
