"""The declared row filter. Local Spark has no row filters, so the two statements
that need the engine (`DESCRIBE TABLE EXTENDED`, `ALTER TABLE ... SET ROW FILTER`)
are replaced by a stand-in that behaves like a catalog with them."""

from __future__ import annotations

import logging
from typing import Any

import pytest

from pipetree.adapters.spark import row_filter as rf
from pipetree.adapters.spark.adapter import SparkAdapter
from pipetree.adapters.spark.row_filter import (
    RowFilterError,
    ensure_row_filter,
    row_filter_applies,
)
from pipetree.model import Table
from pipetree.platform.databricks import DatabricksPlatform
from pipetree.platform.local import LocalPlatform

FILTER = {"function": "security.customer_filter", "columns": ["partner_id"]}


def make_table(name: str = "fact", strategy: str = "replace", **overrides: Any) -> Table:
    raw: dict[str, Any] = {
        "name": name,
        "layer": "rftest",
        "table_schema": "rftest",
        "fqn": f"rftest.{name}",
        "strategy": strategy,
        "row_filter": FILTER,
        **overrides,
    }
    return Table.model_validate(raw)


class Catalog:
    """What the engine would know: the filter of each table, and every statement run."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, refuse: bool = False) -> None:
        self.filters: dict[str, str] = {}
        self.statements: list[str] = []
        self.rows_when_set: dict[str, int] = {}
        self._refuse = refuse
        monkeypatch.setattr(rf, "_describe", self._describe)
        monkeypatch.setattr(rf, "_execute", self._execute)

    def _describe(self, spark: Any, fqn: str) -> list[dict[str, str | None]]:
        rows: list[dict[str, str | None]] = [{"col_name": "id", "data_type": "int"}]
        rows.append({"col_name": None, "data_type": None})
        if fqn in self.filters:
            rows.append({"col_name": "Row Filter", "data_type": self.filters[fqn]})
        return rows

    def _execute(self, spark: Any, statement: str) -> None:
        if self._refuse:
            raise PermissionError("User does not have EXECUTE on Routine\nstack trace ...")
        self.statements.append(statement)
        fqn = statement.split()[2]
        function, columns = statement.split(" SET ROW FILTER ")[1].split(" ON ")
        self.filters[fqn] = f"`main`.`{function.replace('.', '`.`')}` ON {columns.replace('`', '')}"
        if spark is not None:
            self.rows_when_set[fqn] = spark.table(fqn).count()


DATABRICKS = DatabricksPlatform(catalog="main")


# ------------------------------------------------------------ does it apply


def test_a_table_without_a_row_filter_needs_none():
    table = make_table(row_filter=None)

    assert row_filter_applies(table, LocalPlatform(), ["id"]) is False


def test_a_platform_without_row_filters_fails_the_table():
    with pytest.raises(RowFilterError, match="platform 'local' has no row filters"):
        row_filter_applies(make_table(), LocalPlatform(), ["id", "partner_id"])


def test_the_filter_applies_when_the_table_has_its_columns_in_any_case():
    assert row_filter_applies(make_table(), DATABRICKS, ["id", "Partner_ID"]) is True


def test_a_missing_filter_column_fails_the_table_by_default():
    with pytest.raises(RowFilterError, match="needs column\\(s\\) partner_id"):
        row_filter_applies(make_table(), DATABRICKS, ["id"])


def test_a_missing_filter_column_can_be_skipped(caplog):
    table = make_table(row_filter={**FILTER, "on_missing_columns": "skip"})

    with caplog.at_level(logging.INFO):
        assert row_filter_applies(table, DATABRICKS, ["id"]) is False

    assert "no row filter - the table has no column partner_id" in caplog.text


# ------------------------------------------------------------ setting it


def test_a_table_without_a_filter_gets_it(monkeypatch):
    catalog = Catalog(monkeypatch)

    assert ensure_row_filter(None, make_table()) is True  # type: ignore[arg-type]

    assert catalog.statements == [
        "ALTER TABLE rftest.fact SET ROW FILTER security.customer_filter ON (`partner_id`)"
    ]


@pytest.mark.parametrize(
    "described",
    [
        "`main`.`security`.`customer_filter` ON (partner_id)",
        "security.customer_filter ON (`Partner_ID`)",
        "  `MAIN`.`Security`.`Customer_Filter`  on ( partner_id ) ",
    ],
)
def test_a_table_that_carries_the_declared_filter_is_left_alone(monkeypatch, described):
    catalog = Catalog(monkeypatch)
    catalog.filters["rftest.fact"] = described

    assert ensure_row_filter(None, make_table()) is False  # type: ignore[arg-type]

    assert catalog.statements == []


@pytest.mark.parametrize(
    "described",
    [
        "`main`.`security`.`other_filter` ON (partner_id)",
        "`main`.`security`.`not_customer_filter` ON (partner_id)",
        "`main`.`security`.`customer_filter` ON (tenant_id)",
        "`main`.`security`.`customer_filter` ON (partner_id, region)",
        "something the catalog never printed before",
    ],
)
def test_a_different_filter_is_replaced_by_the_declared_one(monkeypatch, described):
    catalog = Catalog(monkeypatch)
    catalog.filters["rftest.fact"] = described

    assert ensure_row_filter(None, make_table()) is True  # type: ignore[arg-type]

    assert len(catalog.statements) == 1


def test_a_filter_that_cannot_be_set_raises_with_the_first_line_of_the_cause(monkeypatch):
    Catalog(monkeypatch, refuse=True)

    with pytest.raises(RowFilterError) as exc:
        ensure_row_filter(None, make_table())  # type: ignore[arg-type]

    message = str(exc.value)
    assert "could not be set, so the table was not written" in message
    assert "PermissionError: User does not have EXECUTE on Routine" in message
    assert "stack trace" not in message


@pytest.mark.spark
def test_the_real_statements_reach_the_engine(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS rftest")
    spark.createDataFrame([(1, 7)], "id int, partner_id int").write.format("delta").mode(
        "overwrite"
    ).saveAsTable("rftest.engine")

    # Local Delta has no row filter: nothing is described, and the ALTER is refused.
    assert rf._described_row_filter(spark, "rftest.engine") is None
    with pytest.raises(RowFilterError, match="could not be set"):
        ensure_row_filter(spark, make_table("engine"))


# ------------------------------------------------------------ through the adapter


def _adapter(spark, tmp_path, sql: str) -> SparkAdapter:
    (tmp_path / "logic.sql").write_text(sql)
    return SparkAdapter(spark, systems={}, base_dir=tmp_path, platform=DATABRICKS)


@pytest.mark.spark
@pytest.mark.parametrize(
    ("strategy", "extra"),
    [
        ("replace", {}),
        ("append", {}),
        ("scd1", {"business_key": ["id"]}),
        ("scd2", {"business_key": ["id"], "merge": {"snapshot": True}}),
        ("scd1", {"business_key": ["id"], "surrogate_key": "sid", "unknown_member": True}),
    ],
)
def test_a_new_table_gets_the_filter_before_its_first_row(
    spark, tmp_path, monkeypatch, strategy, extra
):
    catalog = Catalog(monkeypatch)
    name = f"first_{strategy}_{len(extra)}"
    table = make_table(name, strategy, logic="logic.sql", **extra)
    adapter = _adapter(spark, tmp_path, "SELECT 1 AS id, 7 AS partner_id")

    result = adapter.run_table(table, execution_id=1)

    assert catalog.rows_when_set == {table.fqn: 0}
    assert result is not None and result["rows_written"] == 1
    assert result["row_filter_set"] == "security.customer_filter"
    assert spark.table(table.fqn).filter("id = 1").count() == 1


@pytest.mark.spark
def test_a_later_run_checks_the_filter_and_sets_nothing(spark, tmp_path, monkeypatch):
    catalog = Catalog(monkeypatch)
    table = make_table("later", logic="logic.sql")
    adapter = _adapter(spark, tmp_path, "SELECT 1 AS id, 7 AS partner_id")
    adapter.run_table(table, execution_id=1)

    result = adapter.run_table(table, execution_id=2)

    assert len(catalog.statements) == 1
    assert result is not None and "row_filter_set" not in result


@pytest.mark.spark
def test_an_existing_table_without_the_filter_gets_it_before_the_write(
    spark, tmp_path, monkeypatch
):
    plain = make_table("existing", logic="logic.sql", row_filter=None)
    adapter = _adapter(spark, tmp_path, "SELECT 1 AS id, 7 AS partner_id")
    adapter.run_table(plain, execution_id=1)
    catalog = Catalog(monkeypatch)

    result = adapter.run_table(make_table("existing", logic="logic.sql"), execution_id=2)

    assert catalog.rows_when_set == {"rftest.existing": 1}
    assert result is not None and result["row_filter_set"] == "security.customer_filter"


@pytest.mark.spark
def test_when_the_filter_cannot_be_set_a_new_table_stays_empty(spark, tmp_path, monkeypatch):
    Catalog(monkeypatch, refuse=True)
    table = make_table("refused", logic="logic.sql")
    adapter = _adapter(spark, tmp_path, "SELECT 1 AS id, 7 AS partner_id")

    with pytest.raises(RowFilterError):
        adapter.run_table(table, execution_id=1)

    assert spark.table(table.fqn).count() == 0


@pytest.mark.spark
def test_when_the_filter_cannot_be_set_an_existing_table_is_not_rewritten(
    spark, tmp_path, monkeypatch
):
    plain = make_table("kept", logic="logic.sql", row_filter=None)
    adapter = _adapter(spark, tmp_path, "SELECT 1 AS id, 7 AS partner_id")
    adapter.run_table(plain, execution_id=1)
    Catalog(monkeypatch, refuse=True)

    with pytest.raises(RowFilterError):
        adapter.run_table(make_table("kept", logic="logic.sql"), execution_id=2)

    assert [r["_execution_id"] for r in spark.table("rftest.kept").collect()] == [1]


@pytest.mark.spark
def test_a_table_without_the_filter_columns_is_not_written(spark, tmp_path, monkeypatch):
    Catalog(monkeypatch)
    table = make_table("nocolumn", logic="logic.sql")
    adapter = _adapter(spark, tmp_path, "SELECT 1 AS id")

    with pytest.raises(RowFilterError, match="needs column"):
        adapter.run_table(table, execution_id=1)

    assert not spark.catalog.tableExists(table.fqn)


@pytest.mark.spark
def test_a_skipped_filter_writes_the_table_without_one(spark, tmp_path, monkeypatch):
    catalog = Catalog(monkeypatch)
    table = make_table(
        "skipped", logic="logic.sql", row_filter={**FILTER, "on_missing_columns": "skip"}
    )
    adapter = _adapter(spark, tmp_path, "SELECT 1 AS id")

    result = adapter.run_table(table, execution_id=1)

    assert catalog.statements == []
    assert result is not None and result["rows_written"] == 1
