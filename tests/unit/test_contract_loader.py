from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from cdc_pipeline.contracts import ContractRegistry, load_registry
from cdc_pipeline.contracts.loader import load_contract
from cdc_pipeline.contracts.models import CheckSpec
from cdc_pipeline.errors import ContractError

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "contracts"
CUSTOMERS = (ROOT / "contracts" / "customers" / "v1.yaml").read_text()
ORDERS = (ROOT / "contracts" / "orders" / "v1.yaml").read_text()


def test_real_contracts_load(registry: ContractRegistry) -> None:
    assert registry.active_versions() == {"customers": 1, "products": 1, "orders": 1}
    customers = registry.active("customers")
    assert customers.column_names == (
        "customer_id",
        "name",
        "email",
        "city",
        "tier",
        "updated_at",
    )
    assert customers.scd2 is not None
    assert customers.scd2.tracked_columns == ("name", "email", "city", "tier")
    assert customers.column("city").nullable is True
    assert customers.column("tier").checks == (
        CheckSpec("allowed_values", ("bronze", "silver", "gold")),
    )
    assert customers.quality.max_quarantine_rate == 0.05
    assert customers.quality.max_delete_ratio == 0.5
    assert customers.quality.min_events_for_ratio_checks == 20
    price = registry.active("products").column("price")
    assert price.checks == (CheckSpec("min", Decimal("0.01")), CheckSpec("max", Decimal("100000")))
    orders = registry.active("orders")
    assert orders.scd2 is None
    assert orders.column("quantity").checks == (
        CheckSpec("min", Decimal("1")),
        CheckSpec("max", Decimal("100")),
    )
    with pytest.raises(KeyError):
        orders.column("nope")


@pytest.mark.parametrize(
    ("case", "message"),
    [
        ("bad_version_mismatch", "contract_version 3 does not match file v2.yaml"),
        ("bad_unknown_check", "unknown check 'min_length'"),
        ("bad_two_active", "customers: needs exactly one active contract, found 2"),
    ],
)
def test_broken_fixtures_raise(case: str, message: str) -> None:
    with pytest.raises(ContractError, match=message):
        load_registry(FIXTURES / case)


def write(tmp_path: Path, entity: str, text: str, name: str = "v1.yaml") -> Path:
    path = tmp_path / entity / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("[name, email, city, tier]", "[customer_id]", "must not contain customer_id"),
        ("[name, email, city, tier]", "[updated_at]", "must not contain updated_at"),
        ("[name, email, city, tier]", "[nickname]", "nickname is not a column"),
        ("[name, email, city, tier]", "[]", "must not be empty"),
        ("scd2:\n  tracked_columns: [name, email, city, tier]\n", "", "is required for customers"),
        ("- name: updated_at", "- name: changed_at", "`updated_at` is required"),
        ("owner: data-platform\n", "owner: data-platform\ncolour: red\n", "unknown key.*colour"),
        ("owner: data-platform\n", "", "missing key.*owner"),
        ("status: active", "status: live", "unknown status"),
        ("entity: customers", "entity: invoices", "unknown entity"),
        ("source_table: public.customers", "source_table: customers", "source_table must be"),
        ("primary_key: customer_id", "primary_key: name", "non-nullable integer"),
        ("- name: city", "- name: name", "unique"),
        ("- name: city", "- name: City", "invalid column name"),
        (
            "    type: string\n    nullable: true",
            "    type: text\n    nullable: true",
            "unknown type",
        ),
        ("nullable: true", "nullable: maybe", "nullable must be true or false"),
        ("- max_length: 100", "- min: 1", "min does not apply to type string"),
        ("- max_length: 100", "- max_length: 0", "positive integer"),
        ("- max_length: 100", "- regex: '['", "invalid regular expression"),
        ("- min: 1", "- min: one", "must be a number"),
        ("[bronze, silver, gold]", "[1, 2]", "list of string values"),
        ("{tolerance_seconds: 300}", "{seconds: 300}", "missing key.*tolerance_seconds"),
        ("ignored_columns: []", "ignored_columns: [city]", "both declared and ignored: city"),
        ("max_delete_ratio: 0.5", "max_delete_ratio: 1.5", "between 0 and 1"),
        ("min_events_for_ratio_checks: 20", "min_events_for_ratio_checks: 0", "at least 1"),
        ("columns:\n", "columns: {\n", "cannot read"),
    ],
)
def test_loader_rules(tmp_path: Path, old: str, new: str, message: str) -> None:
    assert old in CUSTOMERS
    path = write(tmp_path, "customers", CUSTOMERS.replace(old, new, 1))
    with pytest.raises(ContractError, match=message) as error:
        load_contract(path)
    assert str(path) in str(error.value)  # the message says which file


def test_scd2_is_forbidden_for_orders(tmp_path: Path) -> None:
    path = write(tmp_path, "orders", ORDERS + "\nscd2:\n  tracked_columns: [status]\n")
    with pytest.raises(ContractError, match="not allowed for orders"):
        load_contract(path)


def test_folder_and_file_name_must_match(tmp_path: Path) -> None:
    with pytest.raises(ContractError, match="folder 'products'"):
        load_contract(write(tmp_path, "products", CUSTOMERS))
    with pytest.raises(ContractError, match="v<N>.yaml"):
        load_contract(write(tmp_path, "customers", CUSTOMERS, "latest.yaml"))


def test_registry_needs_every_entity(tmp_path: Path) -> None:
    write(tmp_path, "customers", CUSTOMERS)
    with pytest.raises(ContractError, match="products: needs exactly one active.*found 0"):
        load_registry(tmp_path)
    with pytest.raises(ContractError, match="not found"):
        load_registry(tmp_path / "nowhere")


def test_registry_orders_versions() -> None:
    old = load_contract(FIXTURES / "compat_v2_ignored_column" / "customers" / "v1.yaml")
    new = load_contract(FIXTURES / "compat_v2_ignored_column" / "customers" / "v2.yaml")
    others = [load_contract(ROOT / "contracts" / e / "v1.yaml") for e in ("products", "orders")]
    registry = ContractRegistry([new, *others, old])
    assert [c.contract_version for c in registry.versions("customers")] == [1, 2]
    assert registry.active("customers") == new
