"""`strategy: view` on local Spark."""

from __future__ import annotations

import logging
from typing import Any

import pytest

from pipetree.adapters.spark.adapter import SparkAdapter
from pipetree.adapters.spark.views import ViewError, is_view
from pipetree.model import Table

SCHEMA = "vwtest"


def make_table(name: str, strategy: str = "view", **overrides: Any) -> Table:
    raw: dict[str, Any] = {
        "name": name,
        "layer": SCHEMA,
        "table_schema": SCHEMA,
        "fqn": f"{SCHEMA}.{name}",
        "strategy": strategy,
        "logic": f"{name}.sql",
        **overrides,
    }
    return Table.model_validate(raw)


def _adapter(spark, tmp_path, **logic: str) -> SparkAdapter:
    for name, sql in logic.items():
        (tmp_path / f"{name}.sql").write_text(sql)
    return SparkAdapter(spark, systems={}, base_dir=tmp_path)


def view_comment(spark, fqn: str) -> str | None:
    for row in spark.sql(f"DESCRIBE TABLE EXTENDED {fqn}").collect():
        if (row["col_name"] or "").strip().lower() == "comment":
            return row["data_type"]
    return None


@pytest.mark.spark
def test_the_logic_file_becomes_a_view_that_follows_its_table(spark, tmp_path):
    adapter = _adapter(
        spark,
        tmp_path,
        base="SELECT 1 AS id, 'a' AS name",
        current="-- what is there now\nSELECT id, upper(name) AS name FROM vwtest.base;\n",
    )
    base = make_table("base", "replace")
    adapter.run_table(base, execution_id=1)

    result = adapter.run_table(make_table("current"), execution_id=1)

    assert result == {"view_created": True}
    assert is_view(spark, "vwtest.current")
    assert [tuple(r) for r in spark.table("vwtest.current").collect()] == [(1, "A")]

    # No second run of the view: it shows the table as it is now.
    (tmp_path / "base.sql").write_text("SELECT 2 AS id, 'b' AS name")
    adapter.run_table(base, execution_id=2)
    assert [tuple(r) for r in spark.table("vwtest.current").collect()] == [(2, "B")]


@pytest.mark.spark
def test_a_changed_query_replaces_the_view(spark, tmp_path):
    adapter = _adapter(spark, tmp_path, v="SELECT 1 AS id")
    table = make_table("v")
    adapter.run_table(table, execution_id=1)
    (tmp_path / "v.sql").write_text("SELECT 1 AS id, 'new' AS extra")

    adapter.run_table(table, execution_id=2)

    assert spark.table("vwtest.v").columns == ["id", "extra"]


@pytest.mark.spark
def test_a_view_carries_its_comments(spark, tmp_path, caplog):
    adapter = _adapter(spark, tmp_path, described="SELECT 1 AS id, 'a' AS name")
    table = make_table(
        "described",
        comment="What's current.",
        columns={"ID": "The id.", "nmae": "A typo."},
    )

    with caplog.at_level(logging.WARNING, logger="pipetree.adapters.spark.views"):
        result = adapter.run_table(table, execution_id=1)

    assert result == {"view_created": True, "comments_skipped": ["nmae"]}
    assert "no column nmae" in caplog.text
    assert view_comment(spark, table.fqn) == "What's current."
    described = {f.name: f.metadata.get("comment") for f in spark.table(table.fqn).schema.fields}
    assert described == {"id": "The id.", "name": None}


@pytest.mark.spark
def test_a_table_is_not_replaced_by_a_view(spark, tmp_path):
    adapter = _adapter(spark, tmp_path, kind="SELECT 1 AS id")
    adapter.run_table(make_table("kind", "replace"), execution_id=1)

    with pytest.raises(ViewError, match="a table with this name exists"):
        adapter.run_table(make_table("kind"), execution_id=2)

    assert not is_view(spark, "vwtest.kind")
    assert spark.table("vwtest.kind").count() == 1


@pytest.mark.spark
def test_a_view_is_not_replaced_by_a_table(spark, tmp_path):
    adapter = _adapter(spark, tmp_path, other="SELECT 1 AS id")
    adapter.run_table(make_table("other"), execution_id=1)

    with pytest.raises(ViewError, match="a view with this name exists"):
        adapter.run_table(make_table("other", "replace"), execution_id=2)

    assert is_view(spark, "vwtest.other")


@pytest.mark.spark
def test_a_retry_has_nothing_to_delete_in_a_view(spark, tmp_path):
    adapter = _adapter(spark, tmp_path, retried="SELECT 1 AS id")
    table = make_table("retried")
    adapter.run_table(table, execution_id=1)

    adapter.delete_by_execution_id(table, 1)

    assert is_view(spark, table.fqn)


@pytest.mark.spark
def test_a_name_that_does_not_exist_is_no_view(spark):
    assert not is_view(spark, "vwtest.nothing_here")
