from __future__ import annotations

import pytest

from cdc_pipeline.warehouse.schema import TABLES
from cdc_pipeline.warehouse.sql_templates import param_names, render, select_batch_rows


def quoted(table: str) -> str:
    return f"`p.d.{table}`"


def test_render_qualifies_every_table() -> None:
    template = " ".join(f"{{{name}}}" for name in TABLES)
    assert render(template, quoted) == " ".join(quoted(name) for name in TABLES)


def test_render_leaves_parameters_alone() -> None:
    sql = render("DELETE FROM {fact_orders} WHERE batch_id = @batch_id", quoted)
    assert sql == "DELETE FROM `p.d.fact_orders` WHERE batch_id = @batch_id"


def test_unknown_placeholder_raises() -> None:
    with pytest.raises(KeyError):
        render("SELECT * FROM {no_such_table}", quoted)


def test_param_names() -> None:
    assert param_names("… @a … @b_c … @a") == {"a", "b_c"}
    assert param_names("SELECT 1") == set()


def test_select_batch_rows() -> None:
    assert render(select_batch_rows("stg_orders"), str) == (
        "SELECT * FROM stg_orders WHERE batch_id = @batch_id "
        "ORDER BY kafka_topic, kafka_partition, kafka_offset"
    )
