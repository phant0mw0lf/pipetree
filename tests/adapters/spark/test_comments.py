"""Declared table and column comments, on local Spark and Delta."""

from __future__ import annotations

import logging
from typing import Any

import pytest

from pipetree.adapters.spark import comments as comments_module
from pipetree.adapters.spark.adapter import SparkAdapter
from pipetree.adapters.spark.comments import (
    AUDIT_COLUMN_COMMENTS,
    comment_clause,
    ensure_comments,
    with_audit_comment,
    with_column_comments,
)
from pipetree.model import RESERVED_AUDIT_COLUMNS, Table

SCHEMA = "cmtest"


def make_table(name: str, strategy: str = "replace", **overrides: Any) -> Table:
    raw: dict[str, Any] = {
        "name": name,
        "layer": SCHEMA,
        "table_schema": SCHEMA,
        "fqn": f"{SCHEMA}.{name}",
        "strategy": strategy,
        "logic": "logic.sql",
        **overrides,
    }
    return Table.model_validate(raw)


def _adapter(spark, tmp_path, sql: str = "SELECT 1 AS id, 'a' AS name") -> SparkAdapter:
    (tmp_path / "logic.sql").write_text(sql)
    return SparkAdapter(spark, systems={}, base_dir=tmp_path)


def column_comments(spark, fqn: str) -> dict[str, str | None]:
    return {f.name: f.metadata.get("comment") for f in spark.table(fqn).schema.fields}


def table_comment(spark, fqn: str) -> str | None:
    return comments_module._table_comment(spark, fqn)


def commits(spark, fqn: str) -> int:
    return spark.sql(f"DESCRIBE HISTORY {fqn}").count()


# ------------------------------------------------------------------ no Spark


def test_every_audit_column_has_a_description():
    assert set(AUDIT_COLUMN_COMMENTS) == set(RESERVED_AUDIT_COLUMNS)


def test_a_comment_clause_escapes_quotes_and_backslashes():
    assert comment_clause(None) == ""
    assert comment_clause("it's a\\b") == " COMMENT 'it\\'s a\\\\b'"


def test_a_table_without_comments_is_not_looked_at():
    assert ensure_comments(None, make_table("plain")) == {}  # type: ignore[arg-type]


# ------------------------------------------------------------------ the write


@pytest.mark.spark
def test_a_new_table_gets_its_comments(spark, tmp_path):
    table = make_table("new", comment="Orders, one row per order.", columns={"ID": "The order id."})

    result = _adapter(spark, tmp_path).run_table(table, execution_id=1)

    assert table_comment(spark, table.fqn) == "Orders, one row per order."
    described = column_comments(spark, table.fqn)
    assert described["id"] == "The order id."
    assert described["name"] is None
    # The column comment came with the write; only the table comment needed a statement.
    assert result is not None and result["comments_set"] == ["table"]
    assert commits(spark, table.fqn) == 2


@pytest.mark.spark
@pytest.mark.parametrize("strategy", ["replace", "append", "scd1", "scd2"])
def test_a_new_table_describes_its_audit_columns(spark, tmp_path, strategy):
    extra = {"business_key": ["id"]} if strategy in ("scd1", "scd2") else {}
    table = make_table(f"audit_{strategy}", strategy, **extra)

    _adapter(spark, tmp_path).run_table(table, execution_id=1)

    described = column_comments(spark, table.fqn)
    audit = {c: text for c, text in described.items() if c in RESERVED_AUDIT_COLUMNS}
    assert audit and all(audit[c] == AUDIT_COLUMN_COMMENTS[c] for c in audit)
    assert ("_valid_from" in audit) == (strategy == "scd2")


@pytest.mark.spark
def test_a_table_with_a_surrogate_key_gets_its_comments(spark, tmp_path):
    table = make_table(
        "dim",
        "scd1",
        business_key=["id"],
        surrogate_key="dim_sid",
        columns={"name": "Display name.", "dim_sid": "Generated key."},
    )

    result = _adapter(spark, tmp_path).run_table(table, execution_id=1)

    described = column_comments(spark, table.fqn)
    assert described["name"] == "Display name."
    assert described["_execution_id"] == AUDIT_COLUMN_COMMENTS["_execution_id"]
    # The key is not in the source, so its comment is set after the table exists.
    assert described["dim_sid"] == "Generated key."
    assert result is not None and result["comments_set"] == ["dim_sid"]


@pytest.mark.spark
def test_a_second_run_sets_nothing_and_adds_no_commit_of_its_own(spark, tmp_path):
    table = make_table("again", comment="Stays.", columns={"id": "The id."})
    adapter = _adapter(spark, tmp_path)
    adapter.run_table(table, execution_id=1)
    before = commits(spark, table.fqn)

    result = adapter.run_table(table, execution_id=2)

    assert result is not None and "comments_set" not in result
    assert commits(spark, table.fqn) == before + 1  # the overwrite itself
    assert table_comment(spark, table.fqn) == "Stays."
    assert column_comments(spark, table.fqn)["id"] == "The id."


@pytest.mark.spark
def test_a_changed_declaration_is_applied(spark, tmp_path):
    adapter = _adapter(spark, tmp_path)
    key = {"business_key": ["id"]}
    adapter.run_table(make_table("chg", "scd1", comment="Old.", **key), execution_id=1)
    changed = make_table(
        "chg", "scd1", comment="New, with 'quotes'.", columns={"name": "Now described."}, **key
    )

    result = adapter.run_table(changed, execution_id=2)

    assert result is not None and result["comments_set"] == ["table", "name"]
    assert table_comment(spark, changed.fqn) == "New, with 'quotes'."
    assert column_comments(spark, changed.fqn)["name"] == "Now described."


@pytest.mark.spark
def test_removing_the_declaration_leaves_the_comment(spark, tmp_path):
    adapter = _adapter(spark, tmp_path)
    key = {"business_key": ["id"]}
    adapter.run_table(
        make_table("keep", "scd1", comment="Set once.", columns={"name": "Kept."}, **key),
        execution_id=1,
    )

    result = adapter.run_table(make_table("keep", "scd1", **key), execution_id=2)

    assert result is not None and "comments_set" not in result
    assert table_comment(spark, f"{SCHEMA}.keep") == "Set once."
    assert column_comments(spark, f"{SCHEMA}.keep")["name"] == "Kept."


@pytest.mark.spark
def test_a_declared_column_the_table_lacks_is_noted(spark, tmp_path, caplog):
    table = make_table("typo", columns={"nmae": "A typo.", "name": "Right."})

    with caplog.at_level(logging.WARNING, logger="pipetree.adapters.spark.comments"):
        result = _adapter(spark, tmp_path).run_table(table, execution_id=1)

    assert result is not None and result["comments_skipped"] == ["nmae"]
    assert "comments_set" not in result
    assert "no column nmae" in caplog.text
    assert column_comments(spark, table.fqn)["name"] == "Right."


@pytest.mark.spark
def test_a_comment_that_cannot_be_set_does_not_fail_the_load(spark, tmp_path, monkeypatch, caplog):
    def refuse(spark: Any, statement: str) -> None:
        raise PermissionError("User does not have MODIFY on Table\nstack trace ...")

    monkeypatch.setattr(comments_module, "_execute", refuse)
    table = make_table("denied", comment="Never arrives.")

    with caplog.at_level(logging.WARNING, logger="pipetree.adapters.spark.comments"):
        result = _adapter(spark, tmp_path).run_table(table, execution_id=1)

    assert result is not None and result["rows_written"] == 1
    assert result["comments_failed"] == "PermissionError: User does not have MODIFY on Table"
    assert "comments_set" not in result
    assert table_comment(spark, table.fqn) is None


@pytest.mark.spark
def test_column_comments_keep_other_column_metadata(spark):
    source = spark.range(1).withMetadata("id", {"unit": "count"})
    table = make_table("meta", columns={"id": "The id.", "absent": "Not here."})

    described = with_column_comments(source, table)

    assert described.schema["id"].metadata == {"unit": "count", "comment": "The id."}
    assert with_column_comments(source, make_table("none")) is source


@pytest.mark.spark
def test_only_audit_columns_get_a_description_from_pipetree(spark):
    from pyspark.sql import functions as F

    stamped = spark.range(1).select(
        with_audit_comment(F.lit(1), "_execution_id"), with_audit_comment(F.lit(1), "other")
    )

    assert stamped.schema["_execution_id"].metadata == {
        "comment": AUDIT_COLUMN_COMMENTS["_execution_id"]
    }
    assert stamped.schema["other"].metadata == {}
