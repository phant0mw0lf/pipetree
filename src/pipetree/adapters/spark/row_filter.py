"""A table's declared row filter: set before data is written, checked on every run.

The order is the point. A filter that is applied after the load leaves the
rows readable without it whenever that later step fails or is skipped, while
the load itself reports success. Here the filter comes first:

- a table that does not exist yet is created empty, gets the filter, and is
  loaded afterwards;
- an existing table is checked before the write, and a missing or different
  filter is set first;
- if the filter cannot be set, the table fails and nothing is written.

Row filters are a platform feature (Unity Catalog on Databricks). A platform
says it has them with `supports_row_filters = True`; on any other platform a
table with a `row_filter` fails instead of being written unfiltered.
"""

from __future__ import annotations

import logging
import re

from pyspark.sql import SparkSession

from pipetree.model import RowFilter, Table
from pipetree.platform.base import Platform

_log = logging.getLogger(__name__)

# `DESCRIBE TABLE EXTENDED` reports the filter as "`cat`.`schema`.`fn` ON (a, b)".
_DESCRIBED = re.compile(r"^(?P<function>.+?)\s+ON\s*\((?P<columns>.*)\)\s*$", re.IGNORECASE)


class RowFilterError(RuntimeError):
    """The table's `row_filter` cannot be applied, so the table is not written."""


def row_filter_applies(table: Table, platform: Platform, source_columns: list[str]) -> bool:
    """Whether `table` has to carry its `row_filter` - checked before anything is written.

    False without a `row_filter`, and with `on_missing_columns: skip` when the
    source lacks one of the filter columns. Raises `RowFilterError` when the
    platform has no row filters, or the columns are missing under `fail`."""
    row_filter = table.row_filter
    if row_filter is None:
        return False
    if not getattr(platform, "supports_row_filters", False):
        raise RowFilterError(
            f"{table.fqn}: row_filter is set, but platform {platform.name!r} has no row "
            "filters. Nothing was written: the table would be readable without the filter."
        )
    have = {c.lower() for c in source_columns}
    missing = [c for c in row_filter.columns if c.lower() not in have]
    if not missing:
        return True
    if row_filter.on_missing_columns == "skip":
        _log.info(
            "%s: no row filter - the table has no column %s (on_missing_columns: skip)",
            table.fqn,
            ", ".join(missing),
        )
        return False
    raise RowFilterError(
        f"{table.fqn}: row_filter needs column(s) {', '.join(missing)}, which the table does "
        "not have. Nothing was written. Set row_filter: none on this table, or "
        "on_missing_columns: skip on the filter, if it is meant to stay unfiltered."
    )


def ensure_row_filter(spark: SparkSession, table: Table) -> bool:
    """Make the existing table carry its declared filter. True when it had to be set."""
    row_filter = table.row_filter
    assert row_filter is not None
    current = _described_row_filter(spark, table.fqn)
    if current is not None and _same_filter(current, row_filter):
        return False
    columns = ", ".join(f"`{c}`" for c in row_filter.columns)
    statement = f"ALTER TABLE {table.fqn} SET ROW FILTER {row_filter.function} ON ({columns})"
    try:
        _execute(spark, statement)
    except Exception as exc:
        raise RowFilterError(
            f"{table.fqn}: the row filter {row_filter.function} could not be set, so the "
            f"table was not written. {type(exc).__name__}: {str(exc).splitlines()[0][:400]}"
        ) from exc
    _log.info("%s: row filter %s set on (%s)", table.fqn, row_filter.function, columns)
    return True


def _same_filter(described: str, row_filter: RowFilter) -> bool:
    match = _DESCRIBED.match(described.strip())
    if match is None:
        return False
    function = match["function"].replace("`", "").lower()
    wanted = row_filter.function.replace("`", "").lower()
    # The catalog reports the full name; the config may leave the catalog out.
    if function != wanted and not function.endswith("." + wanted):
        return False
    columns = [c.strip().strip("`").lower() for c in match["columns"].split(",")]
    return columns == [c.lower() for c in row_filter.columns]


def _described_row_filter(spark: SparkSession, fqn: str) -> str | None:
    for row in _describe(spark, fqn):
        if (row["col_name"] or "").strip().lower() == "row filter":
            return row["data_type"]
    return None


def _describe(spark: SparkSession, fqn: str) -> list:
    """`DESCRIBE TABLE EXTENDED` rows. Its own function so tests can stand in for
    an engine with row filters."""
    return spark.sql(f"DESCRIBE TABLE EXTENDED {fqn}").collect()


def _execute(spark: SparkSession, statement: str) -> None:
    spark.sql(statement)
