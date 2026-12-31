"""`strategy: view`: the logic file becomes a view instead of a table.

Nothing is written. The view is created (or replaced) with the SQL of the
logic file, so it always shows what the tables it reads hold at the moment
it is queried. That fits columns that depend on the clock, and thin layers
that only rename or select.

A view has no rows of its own, and so none of what pipetree does to rows:
no audit columns, no merge, no schema policy. It also cannot carry a row
filter - it shows what the tables below it let through - which is why the
loader refuses the combination.

A name never changes kind by itself. A table where the view should be, or a
view where a table should be, fails with a message that says so; pipetree
does not drop either.
"""

from __future__ import annotations

import logging
from typing import Any

from pyspark.sql import SparkSession

from pipetree.adapters.spark.comments import comment_clause
from pipetree.adapters.spark.schema_ops import ensure_schema
from pipetree.model import Table

_log = logging.getLogger(__name__)


class ViewError(RuntimeError):
    """The view cannot be created, or a view stands where a table is to be written."""


def create_view(spark: SparkSession, table: Table, sql: str) -> dict[str, Any]:
    """Create or replace `table` as a view over `sql`. Returns the run details."""
    ensure_schema(spark, table.fqn.split(".")[0])
    if spark.catalog.tableExists(table.fqn) and not is_view(spark, table.fqn):
        raise ViewError(
            f"{table.fqn}: strategy is view, but a table with this name exists. pipetree does "
            "not drop it: drop the table yourself, or give the view another name."
        )
    select = sql.strip().rstrip(";").rstrip()
    columns, skipped = _column_list(spark, table, select)
    spark.sql(
        f"CREATE OR REPLACE VIEW {table.fqn}{columns}{comment_clause(table.comment)} AS\n{select}"
    )
    _log.info("%s: view created", table.fqn)
    details: dict[str, Any] = {"view_created": True}
    if skipped:
        _log.warning(
            "%s: no column %s to put the declared comment on", table.fqn, ", ".join(skipped)
        )
        details["comments_skipped"] = skipped
    return details


def is_view(spark: SparkSession, fqn: str) -> bool:
    """Whether `fqn` names a view. False when it does not exist or cannot be read."""
    try:
        return spark.catalog.getTable(fqn).tableType.upper() == "VIEW"
    except Exception:
        return False


def _column_list(spark: SparkSession, table: Table, select: str) -> tuple[str, list[str]]:
    """The view's column list, which is where a view takes column comments. Without
    declared comments there is no list and the view follows the query's columns."""
    if not table.columns:
        return "", []
    wanted = {column.lower(): (column, text) for column, text in table.columns.items()}
    parts: list[str] = []
    for name in spark.sql(select).columns:
        _, text = wanted.pop(name.lower(), (name, None))
        parts.append(f"`{name}`{comment_clause(text)}")
    return f" ({', '.join(parts)})", [column for column, _ in wanted.values()]
