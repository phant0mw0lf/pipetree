"""Table and column comments: the description a catalog shows next to the data.

A table declares `comment` and `columns` (column: text). pipetree writes them
with as few extra commits as it can:

- Column comments travel in the DataFrame's column metadata, so a table that
  is created or overwritten by the run gets them in the write itself. That
  matters for `replace`: an overwrite replaces the schema, and with it every
  column comment set from outside.
- After the write the table is compared with the declaration, and only what
  differs is set (`COMMENT ON TABLE`, `ALTER COLUMN ... COMMENT`). A table
  that already says what the config says is not touched.

pipetree's own audit columns are described the same way, at creation only: an
existing table is never altered for them.

A comment is documentation, not protection. If it cannot be set (no
permission, an engine without the statement), the load stands and the run
notes it.
"""

from __future__ import annotations

import logging
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession

from pipetree.model import Table

_log = logging.getLogger(__name__)

_TIMESTAMP = "UTC, as the number yyMMddHHmmssSSS"

AUDIT_COLUMN_COMMENTS: dict[str, str] = {
    "_inserted_at": f"pipetree: when the row was first written ({_TIMESTAMP}).",
    "_updated_at": f"pipetree: when the row was last written ({_TIMESTAMP}).",
    "_is_deleted": "pipetree: true when the source deleted the row (soft delete).",
    "_execution_id": "pipetree: id of the run that last wrote the row; joins to the run log.",
    "_source_system": "pipetree: the system the row was read from; empty for a logic table.",
    "_valid_from": f"pipetree: start of this version's validity ({_TIMESTAMP}).",
    "_valid_to": f"pipetree: end of this version's validity ({_TIMESTAMP}); empty while current.",
    "_is_current": "pipetree: true for the version that is valid now.",
}


def with_audit_comment(value: Column, name: str) -> Column:
    """`value` named `name`, carrying pipetree's description if it is an audit column."""
    comment = AUDIT_COLUMN_COMMENTS.get(name)
    if comment is None:
        return value.alias(name)
    return value.alias(name, metadata={"comment": comment})


def with_column_comments(source: DataFrame, table: Table) -> DataFrame:
    """`source` with the table's declared column comments in its column metadata."""
    if not table.columns:
        return source
    wanted = {column.lower(): text for column, text in table.columns.items()}
    for field in source.schema.fields:
        text = wanted.get(field.name.lower())
        if text is not None and field.metadata.get("comment") != text:
            source = source.withMetadata(field.name, {**field.metadata, "comment": text})
    return source


def ensure_comments(spark: SparkSession, table: Table) -> dict[str, Any]:
    """Make the written table carry its declared comments. Returns the run details:
    `comments_set` (what had to be set), `comments_skipped` (declared columns the
    table does not have) and `comments_failed` (why the rest could not be set)."""
    if table.comment is None and not table.columns:
        return {}
    changed: list[str] = []
    skipped: list[str] = []
    details: dict[str, Any] = {}
    try:
        if table.comment is not None and _table_comment(spark, table.fqn) != table.comment:
            _execute(spark, f"COMMENT ON TABLE {table.fqn} IS {_literal(table.comment)}")
            changed.append("table")
        fields = {f.name.lower(): f for f in spark.table(table.fqn).schema.fields}
        for column, text in table.columns.items():
            field = fields.get(column.lower())
            if field is None:
                skipped.append(column)
            elif field.metadata.get("comment") != text:
                _execute(
                    spark,
                    f"ALTER TABLE {table.fqn} ALTER COLUMN `{field.name}` COMMENT {_literal(text)}",
                )
                changed.append(field.name)
    except Exception as exc:
        reason = f"{type(exc).__name__}: {str(exc).splitlines()[0][:300]}"
        _log.warning("%s: comments could not be set. %s", table.fqn, reason)
        details["comments_failed"] = reason
    if changed:
        _log.info("%s: comment set on %s", table.fqn, ", ".join(changed))
        details["comments_set"] = changed
    if skipped:
        _log.warning(
            "%s: no column %s to put the declared comment on", table.fqn, ", ".join(skipped)
        )
        details["comments_skipped"] = skipped
    return details


def comment_clause(text: str | None) -> str:
    """` COMMENT '...'` for a column or table definition, or nothing."""
    return f" COMMENT {_literal(text)}" if text else ""


def _table_comment(spark: SparkSession, fqn: str) -> str | None:
    for row in spark.sql(f"DESCRIBE TABLE EXTENDED {fqn}").collect():
        if (row["col_name"] or "").strip().lower() == "comment":
            return row["data_type"]
    return None


def _literal(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _execute(spark: SparkSession, statement: str) -> None:
    spark.sql(statement)
