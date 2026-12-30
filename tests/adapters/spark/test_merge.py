import datetime
import decimal
import logging
from typing import Any

import pytest

from pipetree.adapters.spark.merge import (
    _in_place_update,
    drop_null_business_keys,
    merge_append,
    merge_replace,
    merge_scd1,
    merge_scd2,
    seed_unknown_member,
    strip_reserved_columns,
)
from pipetree.model import Table

pytestmark = pytest.mark.spark

DATE_2026 = datetime.date(2026, 1, 1)


def make_table(name: str, strategy: str, **overrides: Any) -> Table:
    # model_validate (rather than the Table(...) constructor) accepts raw
    # dicts for nested fields like `merge`, matching how config really
    # builds a Table from parsed YAML.
    raw: dict[str, Any] = {
        "name": name,
        "layer": "test",
        "table_schema": f"test_{strategy}",
        "fqn": f"test_{strategy}.{name}",
        "strategy": strategy,
        "business_key": ["id"],
        **overrides,
    }
    return Table.model_validate(raw)


def rows(df, key="id"):
    return {r[key]: r.asDict() for r in df.collect()}


# ---------------------------------------------------------------- replace


def test_replace_creates_the_table_on_first_run(spark):
    table = make_table("customer", "replace")
    source = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"])

    result = merge_replace(spark, table, source, execution_id=1, source_system="crm")

    written = spark.table(table.fqn)
    assert result["rows_written"] == 2
    assert {r["name"] for r in written.collect()} == {"a", "b"}
    assert {r["_execution_id"] for r in written.collect()} == {1}


def test_replace_fully_overwrites_on_the_next_run(spark):
    table = make_table("orders", "replace")
    merge_replace(spark, table, spark.createDataFrame([(1, "a")], ["id", "name"]), 1, "crm")

    merge_replace(spark, table, spark.createDataFrame([(2, "b")], ["id", "name"]), 2, "crm")

    written = rows(spark.table(table.fqn))
    assert set(written) == {2}


# ----------------------------------------------------------------- append


def test_append_creates_the_table_on_first_run(spark):
    table = make_table("events", "append")
    source = spark.createDataFrame([(1, "click")], ["id", "kind"])

    result = merge_append(spark, table, source, execution_id=1, source_system="web")

    assert result["rows_written"] == 1
    written = spark.table(table.fqn).collect()[0]
    assert written["_inserted_at"] == written["_updated_at"]


def test_append_adds_rows_without_removing_existing_ones(spark):
    table = make_table("events2", "append")
    merge_append(spark, table, spark.createDataFrame([(1, "click")], ["id", "kind"]), 1, "web")

    merge_append(spark, table, spark.createDataFrame([(2, "view")], ["id", "kind"]), 2, "web")

    assert set(rows(spark.table(table.fqn))) == {1, 2}


# ------------------------------------------------------------------ scd1


def test_scd1_seeds_the_table_on_first_run(spark):
    table = make_table("customer1", "scd1")
    source = spark.createDataFrame([(1, "Alice"), (2, "Bob")], ["id", "name"])

    result = merge_scd1(spark, table, source, execution_id=1, source_system="crm")

    written = rows(spark.table(table.fqn))
    assert result["rows_written"] == 2
    assert written[1]["name"] == "Alice"
    assert written[1]["_is_deleted"] is False


def test_scd1_updates_a_changed_row_and_inserts_a_new_one(spark):
    table = make_table("customer2", "scd1")
    merge_scd1(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    merge_scd1(
        spark,
        table,
        spark.createDataFrame([(1, "Alice Renamed"), (2, "Bob")], ["id", "name"]),
        2,
        "crm",
    )

    written = rows(spark.table(table.fqn))
    assert written[1]["name"] == "Alice Renamed"
    assert written[1]["_execution_id"] == 2
    assert written[2]["name"] == "Bob"


def test_scd1_does_not_touch_updated_at_when_nothing_changed(spark):
    table = make_table("customer3", "scd1")
    merge_scd1(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")
    first_updated_at = rows(spark.table(table.fqn))[1]["_updated_at"]

    merge_scd1(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 2, "crm")

    written = rows(spark.table(table.fqn))[1]
    assert written["_updated_at"] == first_updated_at
    assert written["_execution_id"] == 1  # untouched: still stamped by the original run


def test_scd1_soft_delete_marks_is_deleted_and_keeps_the_row(spark):
    table = make_table(
        "customer5",
        "scd1",
        merge={"delete_when": "is_deleted_flag = true", "delete_mode": "soft"},
    )
    merge_scd1(
        spark,
        table,
        spark.createDataFrame([(1, "Alice", False)], ["id", "name", "is_deleted_flag"]),
        1,
        "crm",
    )

    merge_scd1(
        spark,
        table,
        spark.createDataFrame([(1, "Alice", True)], ["id", "name", "is_deleted_flag"]),
        2,
        "crm",
    )

    written = rows(spark.table(table.fqn))[1]
    assert written["_is_deleted"] is True


_SOFT_COLS = ["id", "name", "is_deleted_flag"]


def _soft_table(name: str, **overrides: Any) -> Table:
    return make_table(
        name,
        "scd1",
        merge={"delete_when": "is_deleted_flag = true", "delete_mode": "soft"},
        **overrides,
    )


def _soft_run(spark, table, data, execution_id):
    merge_scd1(spark, table, spark.createDataFrame(data, _SOFT_COLS), execution_id, "crm")


def test_scd1_soft_deleted_key_that_returns_with_identical_values_is_active_again(spark):
    table = _soft_table("revive_same")
    _soft_run(spark, table, [(1, "Alice", False)], 1)
    _soft_run(spark, table, [(1, "Alice", True)], 2)

    _soft_run(spark, table, [(1, "Alice", False)], 3)

    written = rows(spark.table(table.fqn))[1]
    assert written["_is_deleted"] is False
    assert written["name"] == "Alice"
    assert written["_execution_id"] == 3


def test_scd1_soft_deleted_key_that_returns_with_changed_values_is_active_with_new_values(spark):
    table = _soft_table("revive_changed")
    _soft_run(spark, table, [(1, "Alice", False)], 1)
    _soft_run(spark, table, [(1, "Alice", True)], 2)

    _soft_run(spark, table, [(1, "Alicia", False)], 3)

    written = rows(spark.table(table.fqn))[1]
    assert written["_is_deleted"] is False
    assert written["name"] == "Alicia"
    assert written["_execution_id"] == 3


def test_scd1_revived_row_keeps_its_surrogate_key_and_inserted_at(spark):
    table = _soft_table("revive_sk", surrogate_key="sid")
    _soft_run(spark, table, [(1, "Alice", False), (2, "Bob", False)], 1)
    before = rows(spark.table(table.fqn))
    _soft_run(spark, table, [(1, "Alice", True)], 2)

    _soft_run(spark, table, [(1, "Alice", False)], 3)

    after = rows(spark.table(table.fqn))
    assert after[1]["_is_deleted"] is False
    assert after[1]["sid"] == before[1]["sid"]
    assert after[1]["_inserted_at"] == before[1]["_inserted_at"]
    assert after[2]["sid"] == before[2]["sid"]
    assert spark.table(table.fqn).count() == 2


def test_scd1_deleting_an_already_soft_deleted_row_is_a_no_op(spark):
    table = _soft_table("redelete")
    _soft_run(spark, table, [(1, "Alice", False)], 1)
    _soft_run(spark, table, [(1, "Alice", True)], 2)
    first = rows(spark.table(table.fqn))[1]

    _soft_run(spark, table, [(1, "Alice", True)], 3)

    second = rows(spark.table(table.fqn))[1]
    assert second == first
    assert second["_is_deleted"] is True
    assert second["_execution_id"] == 2


def test_scd1_deleting_a_live_row_soft_deletes_and_bumps_the_audit_columns(spark):
    table = _soft_table("delete_live")
    _soft_run(spark, table, [(1, "Alice", False)], 1)

    _soft_run(spark, table, [(1, "Alice", True)], 2)

    written = rows(spark.table(table.fqn))[1]
    assert written["_is_deleted"] is True
    assert written["_execution_id"] == 2


def test_scd1_deleting_an_absent_key_is_a_no_op(spark):
    table = _soft_table("delete_absent")
    _soft_run(spark, table, [(1, "Alice", False)], 1)

    _soft_run(spark, table, [(9, "Ghost", True)], 2)

    written = rows(spark.table(table.fqn))
    assert set(written) == {1}
    assert written[1]["_execution_id"] == 1


def test_scd1_hard_delete_physically_removes_the_row(spark):
    table = make_table(
        "customer6",
        "scd1",
        merge={"delete_when": "is_deleted_flag = true", "delete_mode": "hard"},
    )
    merge_scd1(
        spark,
        table,
        spark.createDataFrame([(1, "Alice", False)], ["id", "name", "is_deleted_flag"]),
        1,
        "crm",
    )

    merge_scd1(
        spark,
        table,
        spark.createDataFrame([(1, "Alice", True)], ["id", "name", "is_deleted_flag"]),
        2,
        "crm",
    )

    assert 1 not in rows(spark.table(table.fqn))


def test_scd1_deduplicates_the_source_batch_and_reports_it(spark):
    table = make_table("customer7", "scd1", merge={"sequence_by": ["version"]})
    source = spark.createDataFrame(
        [(1, "Alice v1", 1), (1, "Alice v2", 2)], ["id", "name", "version"]
    )

    result = merge_scd1(spark, table, source, execution_id=1, source_system="crm")

    assert result["duplicates_dropped"] == 1
    assert rows(spark.table(table.fqn))[1]["name"] == "Alice v2"


_NAN = float("nan")


def _seq_run(spark, table, data, execution_id):
    df = spark.createDataFrame(data, "id int, name string, seq double")
    return _MERGE[table.strategy](spark, table, df, execution_id, "crm")


def test_scd1_nan_sequence_is_newer_than_any_number(spark):
    table = make_table("nan_scd1", "scd1", merge={"sequence_by": ["seq"]})
    _seq_run(spark, table, [(1, "nan", _NAN)], 1)

    _seq_run(spark, table, [(1, "older", 2.0)], 2)  # older than NaN: ignored
    assert rows(spark.table(table.fqn))[1]["name"] == "nan"

    _seq_run(spark, table, [(1, "equal", _NAN)], 3)  # NaN equals NaN: not older, wins
    assert rows(spark.table(table.fqn))[1]["name"] == "equal"


def test_scd1_nan_sequence_wins_the_dedupe_in_a_batch(spark):
    table = make_table("nan_dedupe", "scd1", merge={"sequence_by": ["seq"]})

    _seq_run(spark, table, [(1, "one", 1.0), (1, "nan", _NAN), (1, "two", 2.0)], 1)

    assert rows(spark.table(table.fqn))[1]["name"] == "nan"


def test_scd2_late_row_after_a_nan_version_is_placed_before_it(spark):
    table = make_table("nan_scd2", "scd2", merge={"sequence_by": ["seq"]})
    _seq_run(spark, table, [(1, "one", 1.0)], 1)
    _seq_run(spark, table, [(1, "nan", _NAN)], 2)

    _seq_run(spark, table, [(1, "two", 2.0)], 3)

    versions = spark.table(table.fqn).collect()
    assert sorted(r["name"] for r in versions) == ["nan", "one", "two"]
    assert [r["name"] for r in versions if r["_is_current"]] == ["nan"]


# ------------------------------------------------------------------ scd2


def test_scd2_seeds_the_table_with_an_open_current_version(spark):
    table = make_table("dim1", "scd2")
    source = spark.createDataFrame([(1, "Alice")], ["id", "name"])

    merge_scd2(spark, table, source, execution_id=1, source_system="crm")

    written = rows(spark.table(table.fqn))[1]
    assert written["_is_current"] is True
    assert written["_valid_to"] is None


def test_scd2_change_closes_old_version_and_opens_a_new_one(spark):
    table = make_table("dim2", "scd2")
    merge_scd2(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    merge_scd2(
        spark, table, spark.createDataFrame([(1, "Alice Renamed")], ["id", "name"]), 2, "crm"
    )

    all_rows = spark.table(table.fqn).filter("id = 1").collect()
    assert len(all_rows) == 2

    closed = [r for r in all_rows if r["_is_current"] is False]
    current = [r for r in all_rows if r["_is_current"] is True]
    assert len(closed) == 1 and closed[0]["name"] == "Alice"
    assert closed[0]["_valid_to"] is not None
    assert len(current) == 1 and current[0]["name"] == "Alice Renamed"
    assert current[0]["_valid_to"] is None


def test_scd2_unchanged_row_stays_as_a_single_current_version(spark):
    table = make_table("dim3", "scd2")
    merge_scd2(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    merge_scd2(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 2, "crm")

    all_rows = spark.table(table.fqn).filter("id = 1").collect()
    assert len(all_rows) == 1
    assert all_rows[0]["_is_current"] is True


def test_scd2_soft_delete_closes_current_version_without_opening_a_new_one(spark):
    table = make_table(
        "dim4",
        "scd2",
        merge={"delete_when": "is_deleted_flag = true", "delete_mode": "soft"},
    )
    merge_scd2(
        spark,
        table,
        spark.createDataFrame([(1, "Alice", False)], ["id", "name", "is_deleted_flag"]),
        1,
        "crm",
    )

    merge_scd2(
        spark,
        table,
        spark.createDataFrame([(1, "Alice", True)], ["id", "name", "is_deleted_flag"]),
        2,
        "crm",
    )

    all_rows = spark.table(table.fqn).filter("id = 1").collect()
    assert len(all_rows) == 1
    assert all_rows[0]["_is_current"] is False
    assert all_rows[0]["_is_deleted"] is True


def test_scd2_new_key_in_a_later_batch_is_inserted_as_current(spark):
    table = make_table("dim5", "scd2")
    merge_scd2(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    merge_scd2(spark, table, spark.createDataFrame([(2, "Bob")], ["id", "name"]), 2, "crm")

    written = rows(spark.table(table.fqn))
    assert set(written) == {1, 2}
    assert written[2]["_is_current"] is True


# ------------------------------------------------------------ unknown_member


def test_seed_unknown_member_inserts_a_minus_one_row(spark):
    table = make_table("dim6", "scd2", unknown_member=True)
    merge_scd2(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    seed_unknown_member(spark, table, execution_id=1)

    written = rows(spark.table(table.fqn))
    assert -1 in written
    assert written[-1]["name"] is None


def test_seed_unknown_member_is_idempotent(spark):
    table = make_table("dim7", "scd2", unknown_member=True)
    merge_scd2(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    seed_unknown_member(spark, table, execution_id=1)
    seed_unknown_member(spark, table, execution_id=2)

    assert len(spark.table(table.fqn).filter("id = -1").collect()) == 1


@pytest.mark.parametrize(
    ("name", "ddl_type", "real_value", "expected_sentinel"),
    [
        ("dim_int", "INT", 1, -1),
        ("dim_bigint", "BIGINT", 1, -1),
        ("dim_dec", "DECIMAL(10,0)", decimal.Decimal(1), decimal.Decimal(-1)),
        ("dim_dbl", "DOUBLE", 1.0, -1.0),
        ("dim_str", "STRING", "DE", None),
        ("dim_date", "DATE", datetime.date(2026, 1, 1), datetime.date(1900, 1, 1)),
        (
            "dim_ts",
            "TIMESTAMP",
            datetime.datetime(2026, 1, 1),
            datetime.datetime(1900, 1, 1),
        ),
    ],
)
def test_seed_unknown_member_uses_a_sentinel_of_the_business_keys_type(
    spark, name, ddl_type, real_value, expected_sentinel
):
    table = make_table(name, "scd1", unknown_member=True)
    source = spark.createDataFrame([(real_value, "x")], f"id {ddl_type}, name STRING")
    merge_scd1(spark, table, source, 1, "crm")

    seed_unknown_member(spark, table, execution_id=1)
    seed_unknown_member(spark, table, execution_id=2)  # still idempotent

    keys = [r["id"] for r in spark.table(table.fqn).collect()]
    assert sorted(keys, key=str) == sorted([real_value, expected_sentinel], key=str)


def _unknown_rows(spark, fqn, key_sql):
    return spark.table(fqn).filter(key_sql).collect()


def test_string_unknown_member_is_null_and_seeding_twice_keeps_one_row(spark):
    table = make_table("dim_null1", "scd1", unknown_member=True)
    merge_scd1(spark, table, spark.createDataFrame([("DE", "x")], "id STRING, name STRING"), 1, "c")

    seed_unknown_member(spark, table, execution_id=1)
    seed_unknown_member(spark, table, execution_id=2)
    seed_unknown_member(spark, table, execution_id=3)

    unknown = _unknown_rows(spark, table.fqn, "id IS NULL")
    assert len(unknown) == 1
    assert unknown[0]["_execution_id"] == 1
    assert spark.table(table.fqn).count() == 2


def test_composite_key_unknown_member_uses_a_sentinel_per_column(spark):
    table = make_table("dim_comp1", "scd1", unknown_member=True, business_key=["id", "code"])
    merge_scd1(
        spark,
        table,
        spark.createDataFrame(
            [(1, "DE", DATE_2026, "x")], "id INT, code STRING, d DATE, name STRING"
        ),
        1,
        "c",
    )

    seed_unknown_member(spark, table, execution_id=1)
    seed_unknown_member(spark, table, execution_id=2)

    unknown = _unknown_rows(spark, table.fqn, "id = -1")
    assert len(unknown) == 1
    assert unknown[0]["code"] is None
    assert unknown[0]["d"] is None  # not a key column: left NULL


def test_composite_key_unknown_member_with_a_date_column(spark):
    table = make_table("dim_comp2", "scd1", unknown_member=True, business_key=["code", "d"])
    merge_scd1(
        spark,
        table,
        spark.createDataFrame([("DE", DATE_2026, "x")], "code STRING, d DATE, name STRING"),
        1,
        "c",
    )

    seed_unknown_member(spark, table, execution_id=1)
    seed_unknown_member(spark, table, execution_id=2)

    unknown = _unknown_rows(spark, table.fqn, "code IS NULL")
    assert len(unknown) == 1
    assert unknown[0]["d"] == datetime.date(1900, 1, 1)


def test_a_legacy_composite_unknown_member_is_recognised_as_already_seeded(spark):
    # Before per-column sentinels, a composite key got -1 in its first
    # column and NULL in the rest. Upgrading must not seed a second row.
    table = make_table("dim_comp3", "scd1", unknown_member=True, business_key=["id", "sub"])
    merge_scd1(
        spark, table, spark.createDataFrame([(1, 1, "x")], "id INT, sub INT, name STRING"), 1, "c"
    )
    spark.sql(
        f"INSERT INTO {table.fqn} "
        "SELECT -1, CAST(NULL AS INT), CAST(NULL AS STRING), 0L, 0L, false, 1L, "
        "CAST(NULL AS STRING)"
    )

    seed_unknown_member(spark, table, execution_id=2)

    assert len(_unknown_rows(spark, table.fqn, "id = -1")) == 1


def test_scd1_remerge_leaves_a_null_keyed_unknown_member_alone(spark):
    table = make_table("dim_null2", "scd1", unknown_member=True)
    merge_scd1(spark, table, spark.createDataFrame([("DE", "x")], "id STRING, name STRING"), 1, "c")
    seed_unknown_member(spark, table, execution_id=1)

    merge_scd1(spark, table, spark.createDataFrame([("DE", "y")], "id STRING, name STRING"), 2, "c")
    seed_unknown_member(spark, table, execution_id=2)

    written = spark.table(table.fqn).collect()
    assert len(written) == 2
    unknown = [r for r in written if r["id"] is None]
    assert len(unknown) == 1
    assert unknown[0]["_execution_id"] == 1  # not touched by the second merge
    assert [r["name"] for r in written if r["id"] == "DE"] == ["y"]


def test_scd2_remerge_does_not_version_a_null_keyed_unknown_member(spark):
    table = make_table("dim_null3", "scd2", unknown_member=True)
    merge_scd2(spark, table, spark.createDataFrame([("DE", "x")], "id STRING, name STRING"), 1, "c")
    seed_unknown_member(spark, table, execution_id=1)

    merge_scd2(spark, table, spark.createDataFrame([("DE", "y")], "id STRING, name STRING"), 2, "c")
    seed_unknown_member(spark, table, execution_id=2)

    unknown = _unknown_rows(spark, table.fqn, "id IS NULL")
    assert len(unknown) == 1
    assert unknown[0]["_is_current"] is True
    assert unknown[0]["_valid_to"] is None
    real = _unknown_rows(spark, table.fqn, "id = 'DE'")
    assert len(real) == 2  # the real row was versioned, as before


def test_seed_unknown_member_rejects_a_key_type_with_no_sentinel(spark):
    table = make_table("dim_bool", "scd1", unknown_member=True)
    merge_scd1(
        spark, table, spark.createDataFrame([(True, "x")], "id BOOLEAN, name STRING"), 1, "c"
    )

    with pytest.raises(ValueError, match="unknown_member.*boolean"):
        seed_unknown_member(spark, table, execution_id=1)


# ------------------------------------------------------------------- init


def test_scd1_init_replaces_the_table_instead_of_merging(spark):
    table = make_table("customer8", "scd1")
    merge_scd1(
        spark, table, spark.createDataFrame([(1, "Alice"), (2, "Bob")], ["id", "name"]), 1, "crm"
    )

    merge_scd1(
        spark, table, spark.createDataFrame([(3, "Carol")], ["id", "name"]), 2, "crm", init=True
    )

    assert set(rows(spark.table(table.fqn))) == {3}


def test_scd2_init_replaces_the_table_instead_of_merging(spark):
    table = make_table("dim8", "scd2")
    merge_scd2(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    merge_scd2(
        spark, table, spark.createDataFrame([(2, "Bob")], ["id", "name"]), 2, "crm", init=True
    )

    written = rows(spark.table(table.fqn))
    assert set(written) == {2}
    assert written[2]["_is_current"] is True


def test_append_init_overwrites_instead_of_appending(spark):
    table = make_table("events3", "append")
    merge_append(spark, table, spark.createDataFrame([(1, "click")], ["id", "kind"]), 1, "web")

    merge_append(
        spark, table, spark.createDataFrame([(2, "view")], ["id", "kind"]), 2, "web", init=True
    )

    assert set(rows(spark.table(table.fqn))) == {2}


def test_replace_accepts_the_init_flag_without_changing_behaviour(spark):
    table = make_table("orders2", "replace")

    result = merge_replace(
        spark, table, spark.createDataFrame([(1, "a")], ["id", "name"]), 1, "crm", init=True
    )

    assert result["rows_written"] == 1


# --------------------------------------------------------------- schema drift


def test_scd1_evolve_adds_a_new_column_and_records_the_drift(spark):
    table = make_table("customer9", "scd1")  # schema_policy defaults to evolve
    merge_scd1(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    result = merge_scd1(
        spark,
        table,
        spark.createDataFrame([(2, "Bob", "bob@example.com")], ["id", "name", "email"]),
        2,
        "crm",
    )

    written = rows(spark.table(table.fqn))
    assert written[2]["email"] == "bob@example.com"
    assert written[1]["email"] is None  # a key the batch does not have keeps a null
    assert any("added: email" in c for c in result["schema_changes"])


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_a_column_added_by_evolve_is_filled_in_unchanged_rows_without_a_new_version(
    spark, strategy
):
    table = make_table(f"evolve_fill_{strategy}", strategy)
    merge = merge_scd1 if strategy == "scd1" else merge_scd2
    before = spark.createDataFrame([(1, "Alice"), (2, "Bob"), (3, "Cara")], "id int, name string")
    merge(spark, table, before, 1, "crm")

    merge(
        spark,
        table,
        spark.createDataFrame(
            [(1, "Alice", "a@example.com"), (2, "Bob", None), (3, "Carla", "c@example.com")],
            "id int, name string, email string",
        ),
        2,
        "crm",
    )

    current = spark.table(table.fqn)
    if strategy == "scd2":
        assert current.count() == 4  # only Cara -> Carla opened a version
        current = current.filter("_is_current = true")
    by_id = {r["id"]: r for r in current.collect()}
    # Unchanged row: the new column is filled in place, the audit columns stay.
    assert (by_id[1]["email"], by_id[1]["_execution_id"]) == ("a@example.com", 1)
    # Nothing to fill: the row is not touched.
    assert (by_id[2]["email"], by_id[2]["_execution_id"]) == (None, 1)
    # A tracked change is written as a change, with the new column.
    assert (by_id[3]["email"], by_id[3]["_execution_id"]) == ("c@example.com", 2)


def test_without_a_known_target_schema_no_column_counts_as_added():
    table = make_table("evolve_fill_unknown", "scd1", merge={"ignore_columns": ["seen"]})

    assert _in_place_update(["id", "name"], table, None) is None
    update = _in_place_update(["id", "name", "seen"], table, None)
    assert update is not None and update[1] == {"seen": "source.seen"}


def test_scd1_a_column_added_by_evolve_is_not_written_into_a_soft_deleted_row(spark):
    table = make_table("evolve_fill_deleted", "scd1", merge={"delete_when": "name = 'gone'"})
    ddl = "id int, name string"
    merge_scd1(spark, table, spark.createDataFrame([(1, "Alice")], ddl), 1, "crm")
    merge_scd1(spark, table, spark.createDataFrame([(1, "gone")], ddl), 2, "crm")

    merge_scd1(
        spark,
        table,
        spark.createDataFrame([(1, "gone", "a@example.com")], ddl + ", email string"),
        3,
        "crm",
    )

    row = rows(spark.table(table.fqn))[1]
    assert (row["_is_deleted"], row["email"], row["_execution_id"]) == (True, None, 2)


@pytest.mark.parametrize("policy", ["evolve", "fail"])
def test_a_literal_column_is_no_schema_drift_on_the_second_run(spark, policy):
    # `'crm' AS origin` is NOT NULL in the batch and nullable in the table.
    table = make_table(f"literal_{policy}", "scd1", schema_policy=policy)
    batch = spark.createDataFrame([(1, "Alice")], "id int, name string").selectExpr(
        "id", "name", "'crm' AS origin"
    )
    assert batch.schema["origin"].nullable is False
    merge_scd1(spark, table, batch, 1, "crm")

    result = merge_scd1(spark, table, batch, 2, "crm")

    assert "schema_changes" not in result


def test_scd2_evolve_adds_a_new_column_and_records_the_drift(spark):
    table = make_table("dim9", "scd2")
    merge_scd2(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    result = merge_scd2(
        spark,
        table,
        spark.createDataFrame([(2, "Bob", "bob@example.com")], ["id", "name", "email"]),
        2,
        "crm",
    )

    written = rows(spark.table(table.fqn))
    assert written[2]["email"] == "bob@example.com"
    assert any("added: email" in c for c in result["schema_changes"])


def test_scd2_ignore_policy_drops_the_new_column_and_keeps_the_target_order(spark):
    table = make_table("dim9_ignore", "scd2", schema_policy="ignore")
    merge_scd2(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    merge_scd2(
        spark,
        table,
        spark.createDataFrame([("Bob", "bob@example.com", 2)], ["name", "email", "id"]),
        2,
        "crm",
    )

    assert "email" not in spark.table(table.fqn).columns
    assert rows(spark.table(table.fqn))[2]["name"] == "Bob"


def test_scd2_evolve_with_a_changed_key_appends_the_new_version_with_the_new_column(spark):
    table = make_table("dim9_version", "scd2")
    merge_scd2(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    merge_scd2(
        spark,
        table,
        spark.createDataFrame([(1, "Alicia", "a@example.com")], ["id", "name", "email"]),
        2,
        "crm",
    )

    versions = spark.table(table.fqn).orderBy("_valid_from", "name").collect()
    assert [(v["name"], v["email"], v["_is_current"]) for v in versions] == [
        ("Alice", None, False),
        ("Alicia", "a@example.com", True),
    ]


def test_scd2_evolve_with_a_late_row_appends_the_late_version_with_the_new_column(spark):
    table = make_table("dim9_late", "scd2", merge={"sequence_by": ["seq"]})
    ddl = "id int, name string, seq int"
    merge_scd2(spark, table, spark.createDataFrame([(1, "a", 1)], ddl), 1, "crm")
    merge_scd2(spark, table, spark.createDataFrame([(1, "c", 3)], ddl), 2, "crm")

    merge_scd2(
        spark,
        table,
        spark.createDataFrame([(1, "b", 2, "b@example.com")], ddl + ", email string"),
        3,
        "crm",
    )

    versions = spark.table(table.fqn).collect()
    assert sorted(v["name"] for v in versions) == ["a", "b", "c"]
    assert {v["name"]: v["email"] for v in versions}["b"] == "b@example.com"
    assert [v["name"] for v in versions if v["_is_current"]] == ["c"]


def test_scd2_late_row_with_a_nan_value_equal_to_the_earlier_version_is_a_no_op(spark):
    table = make_table("nan_value_scd2", "scd2", merge={"sequence_by": ["seq"]})
    ddl = "id int, seq int, val double"
    merge_scd2(spark, table, spark.createDataFrame([(1, 1, _NAN)], ddl), 1, "crm")
    merge_scd2(spark, table, spark.createDataFrame([(1, 3, 5.0)], ddl), 2, "crm")

    # seq 1 says NaN again, which is what the version valid at seq 1 already says (NaN = NaN)
    merge_scd2(spark, table, spark.createDataFrame([(1, 1, _NAN)], ddl), 3, "crm")

    assert spark.table(table.fqn).count() == 2


def test_fail_policy_raises_and_never_writes_on_any_drift(spark):
    table = make_table("customer10", "scd1", schema_policy="fail")
    merge_scd1(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    from pipetree.schema.errors import SchemaError

    with pytest.raises(SchemaError, match="added: email"):
        merge_scd1(
            spark,
            table,
            spark.createDataFrame([(2, "Bob", "bob@example.com")], ["id", "name", "email"]),
            2,
            "crm",
        )

    # the failed attempt must not have touched the table
    assert set(rows(spark.table(table.fqn))) == {1}


def test_ignore_policy_silently_drops_the_new_column(spark):
    table = make_table("customer11", "scd1", schema_policy="ignore")
    merge_scd1(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    result = merge_scd1(
        spark,
        table,
        spark.createDataFrame([(2, "Bob", "bob@example.com")], ["id", "name", "email"]),
        2,
        "crm",
    )

    written = rows(spark.table(table.fqn))
    assert "email" not in spark.table(table.fqn).columns
    assert written[2]["name"] == "Bob"
    assert len(result["schema_changes"]) == 1


def test_evolve_allows_a_safe_widening_without_failing(spark):
    table = make_table("customer12", "scd1")
    merge_scd1(
        spark,
        table,
        spark.createDataFrame([(1, "Alice")], ["id", "name"]).selectExpr(
            "cast(id as int) as id", "name"
        ),
        1,
        "crm",
    )

    # id arrives as bigint this time - a safe widening from int, not a failure
    result = merge_scd1(spark, table, spark.createDataFrame([(2, "Bob")], ["id", "name"]), 2, "crm")

    assert result["schema_changes"]
    assert set(rows(spark.table(table.fqn))) == {1, 2}


def test_evolve_rejects_an_unsafe_retype(spark):
    table = make_table("customer13", "scd1")
    merge_scd1(spark, table, spark.createDataFrame([(1, "Alice")], ["id", "name"]), 1, "crm")

    from pipetree.schema.errors import SchemaError

    with pytest.raises(SchemaError, match="unsafe retype"):
        merge_scd1(
            spark,
            table,
            spark.createDataFrame([("2", "Bob")], ["id", "name"]),  # id is now a string
            2,
            "crm",
        )


# ------------------------------------------------- reserved audit columns


def test_strip_reserved_columns_drops_only_exact_reserved_names_and_logs_them(spark, caplog):
    table = make_table("strip1", "scd1")
    source = spark.createDataFrame(
        [(1, "a", 5, True, "x", "__keep__")],
        ["id", "name", "_execution_id", "_is_current", "_note", "__pipetree_is_delete__"],
    )

    with caplog.at_level(logging.DEBUG, logger="pipetree.adapters.spark"):
        stripped = strip_reserved_columns(source, table)

    assert stripped.columns == ["id", "name", "_note", "__pipetree_is_delete__"]
    assert "test_scd1.strip1" in caplog.text
    assert "_execution_id, _is_current" in caplog.text


def test_strip_reserved_columns_is_a_noop_without_reserved_columns(spark, caplog):
    table = make_table("strip2", "scd1")
    source = spark.createDataFrame([(1, "a")], ["id", "name"])

    with caplog.at_level(logging.DEBUG, logger="pipetree.adapters.spark"):
        stripped = strip_reserved_columns(source, table)

    assert stripped is source
    assert caplog.text == ""


def test_drop_null_business_keys_drops_a_null_in_any_key_column(spark):
    table = make_table("dropnull1", "scd1", unknown_member=True, business_key=["id", "code"])
    source = spark.createDataFrame(
        [(1, "DE"), (2, None), (None, "FR"), (3, "IT")], "id INT, code STRING"
    )

    kept, dropped = drop_null_business_keys(source, table)

    assert dropped == 2
    assert sorted(r["id"] for r in kept.collect()) == [1, 3]


def test_drop_null_business_keys_is_a_noop_for_replace_and_append_without_unknown_member(spark):
    table = make_table("dropnull2", "replace")
    source = spark.createDataFrame([(None, "x")], "id STRING, name STRING")

    kept, dropped = drop_null_business_keys(source, table)

    assert kept is source
    assert dropped == 0


@pytest.mark.parametrize("strategy,merge_fn", [("scd1", merge_scd1), ("scd2", merge_scd2)])
@pytest.mark.parametrize("path", ["first_run", "init"])
def test_duplicates_are_warned_about_and_reported_on_the_seed_paths(
    spark, caplog, strategy, merge_fn, path
):
    table = make_table(f"dupseed_{path}", strategy, merge={"sequence_by": ["version"]})
    if path == "init":  # the table exists, init reloads it from scratch
        merge_fn(
            spark,
            table,
            spark.createDataFrame([(9, "old", 1)], ["id", "name", "version"]),
            1,
            "crm",
        )
    source = spark.createDataFrame([(1, "v1", 1), (1, "v2", 2)], ["id", "name", "version"])

    with caplog.at_level(logging.WARNING, logger="pipetree"):
        result = merge_fn(spark, table, source, 2, "crm", init=path == "init")

    assert result["duplicates_dropped"] == 1
    messages = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any(
        "dropped 1 duplicate row(s) for key (id) - kept the highest (version)" in m
        for m in messages
    )


# ------------------------------------------- delete_mode ignore (delete_mode ignore)
# `ignore` drops the source's delete signal entirely: a delete row behaves as if
# it were not in the batch (never inserted, never part of the duplicate
# resolution, never counted in `duplicates_dropped`).

_DEL_COLS = ["id", "name", "is_deleted_flag", "seq"]
_MERGE = {"scd1": merge_scd1, "scd2": merge_scd2}


def _del_table(name: str, strategy: str, mode: str) -> Table:
    return make_table(
        f"{name}_{strategy}",
        strategy,
        merge={
            "delete_when": "is_deleted_flag = true",
            "delete_mode": mode,
            "sequence_by": ["seq"],
        },
    )


def _del_run(spark, table, data, execution_id):
    df = spark.createDataFrame(data, _DEL_COLS)
    return _MERGE[table.strategy](spark, table, df, execution_id, "crm")


def _snapshot(spark, table):
    """Every stored row, with the audit columns that show whether it was touched."""
    cols = ["id", "name", "_is_deleted", "_execution_id"]
    if table.strategy == "scd2":
        cols.append("_is_current")
    return sorted(tuple(r[c] for c in cols) for r in spark.table(table.fqn).collect())


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_ignore_delete_row_for_an_existing_key_does_nothing(spark, strategy):
    table = _del_table("ign_existing", strategy, "ignore")
    _del_run(spark, table, [(1, "a", False, 1)], 1)
    before = _snapshot(spark, table)

    _del_run(spark, table, [(1, "a", True, 2)], 2)

    assert _snapshot(spark, table) == before


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_ignore_key_with_only_a_delete_row_is_not_inserted(spark, strategy):
    table = _del_table("ign_only", strategy, "ignore")

    # first run (seed path) ...
    _del_run(spark, table, [(1, "a", False, 1), (2, "gone", True, 1)], 1)
    assert [r[0] for r in _snapshot(spark, table)] == [1]

    # ... and a later run (merge path)
    _del_run(spark, table, [(3, "gone too", True, 2)], 2)
    assert [r[0] for r in _snapshot(spark, table)] == [1]


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
@pytest.mark.parametrize("seeded", [False, True])
def test_ignore_normal_row_wins_over_a_delete_row_with_a_higher_sequence(spark, strategy, seeded):
    table = _del_table(f"ign_seq{int(seeded)}", strategy, "ignore")
    if seeded:
        _del_run(spark, table, [(9, "other", False, 1)], 1)

    result = _del_run(spark, table, [(1, "normal", False, 1), (1, "deleted", True, 5)], 2)

    assert result["duplicates_dropped"] == 0
    assert [(r[0], r[1], r[2]) for r in _snapshot(spark, table) if r[0] == 1] == [
        (1, "normal", False)
    ]


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
@pytest.mark.parametrize("seeded", [False, True])
def test_ignore_only_normal_duplicates_are_counted(spark, strategy, seeded):
    table = _del_table(f"ign_dups{int(seeded)}", strategy, "ignore")
    if seeded:
        _del_run(spark, table, [(9, "other", False, 1)], 1)

    result = _del_run(
        spark,
        table,
        [(1, "v1", False, 1), (1, "v2", False, 2), (1, "deleted", True, 9)],
        2,
    )

    assert result["duplicates_dropped"] == 1
    assert [(r[0], r[1]) for r in _snapshot(spark, table) if r[0] == 1] == [(1, "v2")]


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_ignore_a_null_delete_when_result_keeps_the_row(spark, strategy):
    table = _del_table("ign_null", strategy, "ignore")

    _del_run(spark, table, [(1, "a", None, 1), (2, "b", False, 1)], 1)

    assert [(r[0], r[1]) for r in _snapshot(spark, table)] == [(1, "a"), (2, "b")]


@pytest.mark.parametrize("mode", ["soft", "hard"])
@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_a_null_delete_when_result_is_not_a_delete_on_the_first_load(spark, strategy, mode):
    if strategy == "scd2" and mode == "hard":
        pytest.skip("scd2 has no hard delete")
    table = _del_table(f"null_first_{mode}", strategy, mode)

    _del_run(spark, table, [(1, "a", None, 1), (2, "b", False, 1)], 1)

    assert [(r[0], r[1], r[2]) for r in _snapshot(spark, table)] == [
        (1, "a", False),
        (2, "b", False),
    ]


@pytest.mark.parametrize("mode", ["soft", "hard"])
@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_a_null_delete_when_result_inserts_and_updates_on_a_merge(spark, strategy, mode):
    if strategy == "scd2" and mode == "hard":
        pytest.skip("scd2 has no hard delete")
    table = _del_table(f"null_merge_{mode}", strategy, mode)
    _del_run(spark, table, [(1, "a", False, 1), (2, "b", False, 1)], 1)

    # key 3 is new, key 2 changes: both rows have a NULL flag (key 1 is re-sent unchanged so
    # that Spark can infer the flag column's type)
    _del_run(spark, table, [(3, "c", None, 2), (2, "B", None, 2), (1, "a", False, 2)], 2)

    current = [r for r in _snapshot(spark, table) if strategy == "scd1" or r[4]]
    assert [(r[0], r[1], r[2]) for r in current] == [
        (1, "a", False),
        (2, "B", False),
        (3, "c", False),
    ]


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_soft_delete_row_with_the_higher_sequence_still_wins(spark, strategy):
    table = _del_table("soft_seq", strategy, "soft")
    _del_run(spark, table, [(1, "a", False, 1)], 1)

    result = _del_run(spark, table, [(1, "a", False, 2), (1, "a", True, 5)], 2)

    assert result["duplicates_dropped"] == 1
    assert [r[2] for r in _snapshot(spark, table)] == [True]


def _soft_seq_state(spark, table):
    r = rows(spark.table(table.fqn))[1]
    return r["name"], r["seq"], r["_is_deleted"], r["_execution_id"]


def test_scd1_soft_delete_keeps_its_sequence_so_a_later_lower_row_is_ignored(spark):
    table = _del_table("soft_keeps_seq", "scd1", "soft")
    _del_run(spark, table, [(1, "a", False, 1)], 1)
    _del_run(spark, table, [(1, "a", True, 10)], 2)

    _del_run(spark, table, [(1, "b", False, 5)], 3)

    assert _soft_seq_state(spark, table) == ("a", 10, True, 2)


def test_scd1_soft_delete_stores_the_delete_rows_sequence_and_audit(spark):
    table = _del_table("soft_stores_seq", "scd1", "soft")
    _del_run(spark, table, [(1, "a", False, 1)], 1)

    _del_run(spark, table, [(1, "a", True, 10)], 2)

    assert _soft_seq_state(spark, table) == ("a", 10, True, 2)


def test_scd1_soft_deleted_key_with_an_equal_sequence_revives_the_later_batch_wins(spark):
    table = _del_table("soft_equal_seq", "scd1", "soft")
    _del_run(spark, table, [(1, "a", False, 1)], 1)
    _del_run(spark, table, [(1, "a", True, 10)], 2)

    _del_run(spark, table, [(1, "b", False, 10)], 3)

    assert _soft_seq_state(spark, table) == ("b", 10, False, 3)


def test_scd1_soft_deleted_key_with_a_higher_sequence_revives(spark):
    table = _del_table("soft_higher_seq", "scd1", "soft")
    _del_run(spark, table, [(1, "a", False, 1)], 1)
    _del_run(spark, table, [(1, "a", True, 10)], 2)

    _del_run(spark, table, [(1, "b", False, 11)], 3)

    assert _soft_seq_state(spark, table) == ("b", 11, False, 3)


def test_scd1_older_delete_row_is_ignored_and_a_deleted_row_stays_a_no_op(spark):
    table = _del_table("soft_old_delete", "scd1", "soft")
    _del_run(spark, table, [(1, "a", False, 5)], 1)
    _del_run(spark, table, [(1, "a", True, 3)], 2)
    assert _soft_seq_state(spark, table) == ("a", 5, False, 1)

    _del_run(spark, table, [(1, "a", True, 7)], 3)
    _del_run(spark, table, [(1, "a", True, 8)], 4)  # already deleted: no-op, no bump

    assert _soft_seq_state(spark, table) == ("a", 7, True, 3)


def test_hard_delete_row_with_the_higher_sequence_still_wins(spark):
    table = _del_table("hard_seq", "scd1", "hard")
    _del_run(spark, table, [(1, "a", False, 1)], 1)

    result = _del_run(spark, table, [(1, "a", False, 2), (1, "a", True, 5)], 2)

    assert result["duplicates_dropped"] == 1
    assert _snapshot(spark, table) == []


def test_scd2_with_hard_delete_is_rejected():
    with pytest.raises(ValueError, match="scd2 cannot be combined with delete_mode: hard"):
        _del_table("hard_seq", "scd2", "hard")


# ------------------------------------------------- ignore_columns (ignore_columns alone update in
# place)


def _seen_table(name: str, strategy: str, **merge: Any) -> Table:
    return make_table(name, strategy, merge={"ignore_columns": ["seen"], **merge})


def _seen_df(spark, *data):
    return spark.createDataFrame(list(data), "id int, name string, seen int")


def _run(spark, strategy, table, execution_id, *data):
    merge = merge_scd1 if strategy == "scd1" else merge_scd2
    merge(spark, table, _seen_df(spark, *data), execution_id, "crm")


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_ignored_column_alone_is_updated_in_place_without_a_bump(spark, strategy):
    table = _seen_table(f"ign_alone_{strategy}", strategy)
    _run(spark, strategy, table, 1, (1, "Alice", 100), (2, "Bob", 5))
    before = rows(spark.table(table.fqn))

    _run(spark, strategy, table, 2, (1, "Alice", 200), (2, "Bob", 5))

    after = spark.table(table.fqn).collect()
    assert len(after) == 2  # no new scd2 version
    by_id = {r["id"]: r.asDict() for r in after}
    assert by_id[1]["seen"] == 200
    assert by_id[1]["name"] == "Alice"
    assert by_id[1]["_execution_id"] == 1
    assert by_id[1]["_updated_at"] == before[1]["_updated_at"]
    assert by_id[2] == before[2]  # untouched row stays identical
    if strategy == "scd2":
        assert by_id[1]["_is_current"] is True
        assert by_id[1]["_valid_to"] is None


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_ignored_column_unchanged_leaves_the_table_untouched(spark, strategy):
    table = _seen_table(f"ign_idem_{strategy}", strategy)
    _run(spark, strategy, table, 1, (1, "Alice", 100))
    before = [r.asDict() for r in spark.table(table.fqn).collect()]

    _run(spark, strategy, table, 2, (1, "Alice", 100))

    assert [r.asDict() for r in spark.table(table.fqn).collect()] == before


def test_scd1_tracked_and_ignored_change_updates_everything_and_bumps(spark):
    table = _seen_table("ign_both_scd1", "scd1")
    _run(spark, "scd1", table, 1, (1, "Alice", 100))

    _run(spark, "scd1", table, 2, (1, "Alicia", 200))

    row = rows(spark.table(table.fqn))[1]
    assert (row["name"], row["seen"], row["_execution_id"]) == ("Alicia", 200, 2)


def test_scd2_tracked_and_ignored_change_opens_a_version_with_the_new_value(spark):
    table = _seen_table("ign_both_scd2", "scd2")
    _run(spark, "scd2", table, 1, (1, "Alice", 100))

    _run(spark, "scd2", table, 2, (1, "Alicia", 200))

    all_rows = spark.table(table.fqn).collect()
    closed = [r for r in all_rows if not r["_is_current"]]
    current = [r for r in all_rows if r["_is_current"]]
    assert len(all_rows) == 2
    assert (closed[0]["name"], closed[0]["seen"]) == ("Alice", 100)  # OLD ignored value
    assert (current[0]["name"], current[0]["seen"], current[0]["_execution_id"]) == (
        "Alicia",
        200,
        2,
    )


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_ignored_column_changing_to_and_from_null(spark, strategy):
    table = _seen_table(f"ignored_to_null_{strategy}", strategy)
    _run(spark, strategy, table, 1, (1, "Alice", 100))

    _run(spark, strategy, table, 2, (1, "Alice", None))
    row = spark.table(table.fqn).collect()
    assert len(row) == 1 and row[0]["seen"] is None and row[0]["_execution_id"] == 1

    _run(spark, strategy, table, 3, (1, "Alice", 7))
    row = spark.table(table.fqn).collect()
    assert len(row) == 1 and row[0]["seen"] == 7 and row[0]["_execution_id"] == 1


def test_scd2_in_place_update_never_modifies_a_closed_version(spark):
    table = _seen_table("ign_closed_scd2", "scd2")
    _run(spark, "scd2", table, 1, (1, "Alice", 100))
    _run(spark, "scd2", table, 2, (1, "Alicia", 200))

    _run(spark, "scd2", table, 3, (1, "Alicia", 300))

    all_rows = spark.table(table.fqn).collect()
    closed = [r for r in all_rows if not r["_is_current"]]
    current = [r for r in all_rows if r["_is_current"]]
    assert len(all_rows) == 2
    assert (closed[0]["name"], closed[0]["seen"]) == ("Alice", 100)
    assert (current[0]["seen"], current[0]["_execution_id"]) == (300, 2)


def test_scd1_revived_row_takes_all_columns_and_bumps(spark):
    table = _seen_table("ign_revive_scd1", "scd1", delete_when="name = 'gone'")
    _run(spark, "scd1", table, 1, (1, "Alice", 100))
    _run(spark, "scd1", table, 2, (1, "gone", 100))

    _run(spark, "scd1", table, 3, (1, "Alice", 300))

    row = rows(spark.table(table.fqn))[1]
    assert (row["_is_deleted"], row["seen"], row["_execution_id"]) == (False, 300, 3)


def test_scd1_delete_row_does_not_write_ignored_columns_into_a_soft_deleted_row(spark):
    table = _seen_table("ign_deleted_scd1", "scd1", delete_when="name = 'gone'")
    _run(spark, "scd1", table, 1, (1, "Alice", 100))
    _run(spark, "scd1", table, 2, (1, "gone", 100))

    _run(spark, "scd1", table, 3, (1, "gone", 999))

    row = rows(spark.table(table.fqn))[1]
    assert (row["_is_deleted"], row["seen"], row["_execution_id"]) == (True, 100, 2)


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_ignored_column_added_by_schema_evolution_does_not_count_as_a_change(spark, strategy):
    table = make_table(f"ign_evolve_{strategy}", strategy, merge={"ignore_columns": ["seen"]})
    merge = merge_scd1 if strategy == "scd1" else merge_scd2
    merge(spark, table, spark.createDataFrame([(1, "Alice")], "id int, name string"), 1, "crm")

    merge(spark, table, _seen_df(spark, (1, "Alice", 5)), 2, "crm")

    all_rows = spark.table(table.fqn).collect()
    assert len(all_rows) == 1
    assert all_rows[0]["seen"] == 5  # filled in place: no old value, so not a change
    assert all_rows[0]["_execution_id"] == 1

    merge(spark, table, _seen_df(spark, (1, "Alice", 6)), 3, "crm")
    all_rows = spark.table(table.fqn).collect()
    assert len(all_rows) == 1
    assert all_rows[0]["seen"] == 6 and all_rows[0]["_execution_id"] == 1


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_no_tracked_columns_an_ignored_change_is_in_place_and_nothing_else_is_a_change(
    spark, strategy
):
    table = make_table(f"ign_degenerate_{strategy}", strategy, merge={"ignore_columns": ["seen"]})
    merge = merge_scd1 if strategy == "scd1" else merge_scd2
    merge(spark, table, spark.createDataFrame([(1, 100)], "id int, seen int"), 1, "crm")

    merge(spark, table, spark.createDataFrame([(1, 100)], "id int, seen int"), 2, "crm")
    only = spark.table(table.fqn).collect()
    assert len(only) == 1 and only[0]["_execution_id"] == 1  # idempotent

    merge(spark, table, spark.createDataFrame([(1, 200)], "id int, seen int"), 3, "crm")
    only = spark.table(table.fqn).collect()
    assert len(only) == 1
    assert (only[0]["seen"], only[0]["_execution_id"]) == (200, 1)


def test_scd1_without_ignore_columns_still_bumps_on_any_change(spark):
    table = make_table("ign_none_scd1", "scd1")
    merge_scd1(spark, table, _seen_df(spark, (1, "Alice", 100)), 1, "crm")

    merge_scd1(spark, table, _seen_df(spark, (1, "Alice", 200)), 2, "crm")

    row = rows(spark.table(table.fqn))[1]
    assert (row["seen"], row["_execution_id"]) == (200, 2)


# ---------------------------------- NULL business keys (NULL business keys)
# A composite key with a NULL in ONE component is a legitimate value: it is
# matched null-safely, so the same key hits the same row run after run.

_NK_COLS = "a STRING, b INT, v STRING, del BOOLEAN"


def _nk_table(name: str, strategy: str, mode: str | None = None) -> Table:
    merge: dict[str, Any] = {}
    if mode:
        merge = {"delete_when": "del = true", "delete_mode": mode}
    return make_table(f"{name}_{strategy}", strategy, business_key=["a", "b"], merge=merge)


def _nk_run(spark, table, data, execution_id):
    return _MERGE[table.strategy](
        spark, table, spark.createDataFrame(data, _NK_COLS), execution_id, "crm"
    )


def _nk_state(spark, table):
    cols = ["a", "b", "v", "_is_deleted"] + (["_is_current"] if table.strategy == "scd2" else [])
    return sorted(
        (tuple(r[c] for c in cols) for r in spark.table(table.fqn).collect()),
        key=lambda t: tuple(str(x) for x in t),
    )


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_a_partially_null_composite_key_is_inserted_once_and_never_piles_up(spark, strategy):
    table = _nk_table("nk_once", strategy)
    batch = [(None, 1, "x", False), ("k", None, "y", False)]

    for execution_id in (1, 2, 3):
        _nk_run(spark, table, batch, execution_id)

    expected = [(None, 1, "x", False), ("k", None, "y", False)]
    if strategy == "scd2":
        expected = [(a, b, v, d, True) for a, b, v, d in expected]
    assert _nk_state(spark, table) == sorted(expected, key=lambda t: tuple(str(x) for x in t))


def test_scd1_a_partially_null_key_with_a_changed_value_is_updated_in_place(spark):
    table = _nk_table("nk_upd", "scd1")
    _nk_run(spark, table, [(None, 1, "x", False)], 1)

    _nk_run(spark, table, [(None, 1, "z", False)], 2)
    _nk_run(spark, table, [(None, 1, "z", False)], 3)

    assert _nk_state(spark, table) == [(None, 1, "z", False)]
    assert spark.table(table.fqn).collect()[0]["_execution_id"] == 2


def test_scd2_a_partially_null_key_that_changes_closes_the_old_version(spark):
    table = _nk_table("nk_ver", "scd2")
    _nk_run(spark, table, [(None, 1, "x", False)], 1)

    _nk_run(spark, table, [(None, 1, "z", False)], 2)
    _nk_run(spark, table, [(None, 1, "z", False)], 3)

    assert _nk_state(spark, table) == [
        (None, 1, "x", False, False),
        (None, 1, "z", False, True),
    ]


def test_scd2_a_partially_null_key_that_is_unchanged_stays_one_current_version(spark):
    table = _nk_table("nk_same", "scd2")
    for execution_id in (1, 2, 3):
        _nk_run(spark, table, [("k", None, "x", False)], execution_id)

    assert _nk_state(spark, table) == [("k", None, "x", False, True)]


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_dedupe_treats_the_same_partially_null_key_as_one_key(spark, strategy):
    table = _nk_table("nk_dedupe", strategy)
    batch = [(None, 1, "x", False), (None, 1, "x", False), (None, 2, "y", False)]

    result = _nk_run(spark, table, batch, 1)

    assert result["duplicates_dropped"] == 1
    assert spark.table(table.fqn).count() == 2


@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_dedupe_counts_duplicates_of_a_partially_null_key_on_a_later_run(spark, strategy):
    table = _nk_table("nk_dedupe2", strategy)
    _nk_run(spark, table, [(None, 1, "x", False)], 1)

    result = _nk_run(spark, table, [(None, 1, "x", False), (None, 1, "x", False)], 2)

    assert result["duplicates_dropped"] == 1
    assert spark.table(table.fqn).count() == 1


def test_scd1_hard_delete_of_a_partially_null_key_removes_the_row(spark):
    table = _nk_table("nk_hard", "scd1", "hard")
    _nk_run(spark, table, [(None, 1, "x", False), ("k", None, "y", False)], 1)

    _nk_run(spark, table, [(None, 1, "x", True)], 2)

    assert _nk_state(spark, table) == [("k", None, "y", False)]


def test_scd1_soft_delete_of_a_partially_null_key_marks_the_row(spark):
    table = _nk_table("nk_soft", "scd1", "soft")
    _nk_run(spark, table, [(None, 1, "x", False)], 1)

    _nk_run(spark, table, [(None, 1, "x", True)], 2)
    _nk_run(spark, table, [(None, 1, "x", True)], 3)

    assert _nk_state(spark, table) == [(None, 1, "x", True)]


def test_scd2_delete_of_a_partially_null_key_closes_the_current_version(spark):
    table = _nk_table("nk_del", "scd2", "soft")
    _nk_run(spark, table, [(None, 1, "x", False)], 1)

    _nk_run(spark, table, [(None, 1, "x", True)], 2)
    _nk_run(spark, table, [(None, 1, "x", True)], 3)

    assert _nk_state(spark, table) == [(None, 1, "x", True, False)]


# ------------------------------------------- scd2 version order is not the wall clock


BASE_CLOCK = 260101000000000  # YYMMddHHmmssSSS is a bigint


def _clocked_scd2_run(spark, monkeypatch, table, data, execution_id, clock):
    """One scd2 run whose pipeline clock reads `clock` (a `_valid_from` value)."""
    monkeypatch.setattr(
        "pipetree.adapters.spark.merge.timestamp_bigint", lambda: BASE_CLOCK + clock
    )
    df = spark.createDataFrame(data, ["id", "name", "seq"])
    return merge_scd2(spark, table, df, execution_id, "crm")


def _history(spark, table):
    """(name, seq, _is_current) per version, ordered by sequence then run."""
    return [
        (r["name"], r["seq"], r["_is_current"])
        for r in spark.table(table.fqn).orderBy("seq", "_execution_id").collect()
    ]


@pytest.mark.parametrize("second_run_clock", [1000, 2000], ids=["clock_went_back", "same_clock"])
def test_scd2_latest_version_follows_the_sequence_not_the_clock(
    spark, monkeypatch, second_run_clock
):
    table = make_table(f"clock_{second_run_clock}", "scd2", merge={"sequence_by": ["seq"]})
    _clocked_scd2_run(spark, monkeypatch, table, [(1, "a", 1)], 1, 2000)
    # a run whose clock reads earlier than (or equal to) the first run's
    _clocked_scd2_run(spark, monkeypatch, table, [(1, "b", 2)], 2, second_run_clock)

    # seq 1 arrives late: the latest version is `b` (seq 2), whatever `_valid_from` says
    _clocked_scd2_run(spark, monkeypatch, table, [(1, "x", 1)], 3, 3000)

    assert _history(spark, table) == [("a", 1, False), ("x", 1, False), ("b", 2, True)]


def test_scd2_late_row_equal_to_the_version_valid_at_its_sequence_is_a_no_op_under_clock_skew(
    spark, monkeypatch
):
    table = make_table("clock_noop", "scd2", merge={"sequence_by": ["seq"]})
    _clocked_scd2_run(spark, monkeypatch, table, [(1, "a", 1)], 1, 2000)
    _clocked_scd2_run(spark, monkeypatch, table, [(1, "b", 3)], 2, 1000)
    _clocked_scd2_run(spark, monkeypatch, table, [(1, "c", 5)], 3, 500)

    # seq 3 again, equal to the version valid at seq 3: nothing to add
    _clocked_scd2_run(spark, monkeypatch, table, [(1, "b", 3)], 4, 4000)

    assert _history(spark, table) == [("a", 1, False), ("b", 3, False), ("c", 5, True)]


# ------------------------------------- a delete wins a sequence tie in one batch

_TIE_COLS = ["id", "name", "version", "gone"]


def _tie_table(name: str, strategy: str, mode: str, sequence_by: bool) -> Table:
    merge: dict[str, Any] = {"delete_when": "gone = true", "delete_mode": mode}
    if sequence_by:
        merge["sequence_by"] = ["version"]
    return make_table(name, strategy, merge=merge)


def _tie_run(spark, table, data, execution_id):
    fn = merge_scd1 if table.strategy == "scd1" else merge_scd2
    return fn(spark, table, spark.createDataFrame(data, _TIE_COLS), execution_id, "crm")


_TIE_ROWS = [(1, "bye", 2, True), (1, "keep", 2, False)]


@pytest.mark.parametrize("sequence_by", [True, False])
@pytest.mark.parametrize("delete_first", [True, False])
@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_soft_delete_wins_a_tie_with_a_data_row_on_merge(
    spark, strategy, delete_first, sequence_by
):
    table = _tie_table(f"tie_soft_{delete_first}_{sequence_by}", strategy, "soft", sequence_by)
    _tie_run(spark, table, [(1, "old", 1, False)], 1)
    data = _TIE_ROWS if delete_first else _TIE_ROWS[::-1]

    result = _tie_run(spark, table, data, 2)

    written = spark.table(table.fqn).collect()
    assert [r["_is_deleted"] for r in written] == [True]
    assert [r["name"] for r in written] == ["old"]
    assert result["duplicates_dropped"] == 1


@pytest.mark.parametrize("delete_first", [True, False])
@pytest.mark.parametrize("strategy", ["scd1", "scd2"])
def test_soft_delete_wins_a_tie_with_a_data_row_on_first_load(spark, strategy, delete_first):
    table = _tie_table(f"tie_first_{delete_first}", strategy, "soft", True)
    data = _TIE_ROWS if delete_first else _TIE_ROWS[::-1]

    _tie_run(spark, table, data + [(2, "other", 1, False)], 1)

    assert set(rows(spark.table(table.fqn))) == {2}


@pytest.mark.parametrize("delete_first", [True, False])
def test_hard_delete_wins_a_tie_with_a_data_row(spark, delete_first):
    table = _tie_table(f"tie_hard_{delete_first}", "scd1", "hard", True)
    _tie_run(spark, table, [(1, "old", 1, False)], 1)
    data = _TIE_ROWS if delete_first else _TIE_ROWS[::-1]

    _tie_run(spark, table, data, 2)

    assert 1 not in rows(spark.table(table.fqn))


def test_a_data_row_with_a_higher_sequence_still_beats_a_delete(spark):
    table = _tie_table("tie_higher", "scd1", "soft", True)
    _tie_run(spark, table, [(1, "old", 1, False)], 1)

    _tie_run(spark, table, [(1, "bye", 2, True), (1, "new", 3, False)], 2)

    written = rows(spark.table(table.fqn))[1]
    assert written["name"] == "new"
    assert written["_is_deleted"] is False


# --- MAP columns: Spark has no equality for maps, change detection must not use `<=>` on them ---

MAP_SCHEMA = "id INT, tags MAP<STRING, STRING>"


def test_scd1_leaves_a_row_alone_when_only_the_map_key_order_differs(spark):
    table = make_table("tagged1", "scd1")
    first = spark.createDataFrame([(1, {"a": "1", "b": "2"})], MAP_SCHEMA)
    merge_scd1(spark, table, first, 1, "crm")
    first_updated_at = rows(spark.table(table.fqn))[1]["_updated_at"]

    reordered = spark.createDataFrame([(1, {"b": "2", "a": "1"})], MAP_SCHEMA)
    merge_scd1(spark, table, reordered, 2, "crm")

    written = rows(spark.table(table.fqn))[1]
    assert written["_updated_at"] == first_updated_at
    assert written["_execution_id"] == 1


def test_scd1_updates_a_row_when_a_map_value_changes(spark):
    table = make_table("tagged2", "scd1")
    merge_scd1(spark, table, spark.createDataFrame([(1, {"env": "dev"})], MAP_SCHEMA), 1, "crm")

    merge_scd1(spark, table, spark.createDataFrame([(1, {"env": "prd"})], MAP_SCHEMA), 2, "crm")

    written = rows(spark.table(table.fqn))[1]
    assert written["tags"] == {"env": "prd"}
    assert written["_execution_id"] == 2


def test_scd2_opens_a_version_when_a_map_value_changes(spark):
    table = make_table("tagged3", "scd2")
    merge_scd2(spark, table, spark.createDataFrame([(1, {"env": "dev"})], MAP_SCHEMA), 1, "crm")
    merge_scd2(spark, table, spark.createDataFrame([(1, {"env": "dev"})], MAP_SCHEMA), 2, "crm")
    assert spark.table(table.fqn).count() == 1  # identical map: no new version

    merge_scd2(spark, table, spark.createDataFrame([(1, {"env": "prd"})], MAP_SCHEMA), 3, "crm")

    versions = spark.table(table.fqn)
    assert versions.count() == 2
    assert versions.filter("_is_current = true").first()["tags"] == {"env": "prd"}


# --- nested maps: the canonical form recurses (array_sort cannot order entries holding a map) ---

NESTED_MAP_SCHEMA = "id INT, params MAP<STRING, MAP<STRING, STRING>>"


def test_scd1_leaves_a_row_alone_when_only_nested_map_key_order_differs(spark):
    table = make_table("nested1", "scd1")
    first = spark.createDataFrame([(1, {"job": {"a": "1", "b": "2"}})], NESTED_MAP_SCHEMA)
    merge_scd1(spark, table, first, 1, "crm")

    reordered = spark.createDataFrame([(1, {"job": {"b": "2", "a": "1"}})], NESTED_MAP_SCHEMA)
    merge_scd1(spark, table, reordered, 2, "crm")

    assert rows(spark.table(table.fqn))[1]["_execution_id"] == 1


def test_scd1_updates_a_row_when_a_nested_map_value_changes(spark):
    table = make_table("nested2", "scd1")
    dev = spark.createDataFrame([(1, {"job": {"env": "dev"}})], NESTED_MAP_SCHEMA)
    merge_scd1(spark, table, dev, 1, "crm")

    prd = spark.createDataFrame([(1, {"job": {"env": "prd"}})], NESTED_MAP_SCHEMA)
    merge_scd1(spark, table, prd, 2, "crm")

    written = rows(spark.table(table.fqn))[1]
    assert written["params"] == {"job": {"env": "prd"}}
    assert written["_execution_id"] == 2


def test_scd2_opens_a_version_when_a_nested_map_value_changes(spark):
    table = make_table("nested3", "scd2")
    same = spark.createDataFrame([(1, {"job": {"env": "dev"}})], NESTED_MAP_SCHEMA)
    merge_scd2(spark, table, same, 1, "crm")
    merge_scd2(spark, table, same, 2, "crm")
    assert spark.table(table.fqn).count() == 1

    changed = spark.createDataFrame([(1, {"job": {"env": "prd"}})], NESTED_MAP_SCHEMA)
    merge_scd2(spark, table, changed, 3, "crm")

    versions = spark.table(table.fqn)
    assert versions.count() == 2
    assert versions.filter("_is_current = true").first()["params"] == {"job": {"env": "prd"}}


MAP_IN_CONTAINERS_SCHEMA = (
    "id INT, labels ARRAY<MAP<STRING, STRING>>, attrs STRUCT<tags: MAP<STRING, STRING>, n: INT>"
)


def test_scd1_compares_maps_inside_arrays_and_structs(spark):
    table = make_table("nested4", "scd1")
    first = spark.createDataFrame(
        [(1, [{"a": "1", "b": "2"}], {"tags": {"x": "1", "y": "2"}, "n": 1})],
        MAP_IN_CONTAINERS_SCHEMA,
    )
    merge_scd1(spark, table, first, 1, "crm")

    reordered = spark.createDataFrame(
        [(1, [{"b": "2", "a": "1"}], {"tags": {"y": "2", "x": "1"}, "n": 1})],
        MAP_IN_CONTAINERS_SCHEMA,
    )
    merge_scd1(spark, table, reordered, 2, "crm")
    assert rows(spark.table(table.fqn))[1]["_execution_id"] == 1

    changed = spark.createDataFrame(
        [(1, [{"a": "1", "b": "2"}], {"tags": {"x": "1", "y": "3"}, "n": 1})],
        MAP_IN_CONTAINERS_SCHEMA,
    )
    merge_scd1(spark, table, changed, 3, "crm")
    assert rows(spark.table(table.fqn))[1]["_execution_id"] == 3


def test_scd1_treats_a_reordered_array_of_maps_as_a_change(spark):
    # Array order is meaningful; only map key order is not.
    table = make_table("nested5", "scd1")
    first = spark.createDataFrame(
        [(1, [{"a": "1"}, {"b": "2"}], {"tags": {}, "n": 1})], MAP_IN_CONTAINERS_SCHEMA
    )
    merge_scd1(spark, table, first, 1, "crm")

    swapped = spark.createDataFrame(
        [(1, [{"b": "2"}, {"a": "1"}], {"tags": {}, "n": 1})], MAP_IN_CONTAINERS_SCHEMA
    )
    merge_scd1(spark, table, swapped, 2, "crm")
    assert rows(spark.table(table.fqn))[1]["_execution_id"] == 2


def test_scd2_compares_maps_inside_arrays_and_structs(spark):
    table = make_table("nested4_scd2", "scd2")
    first = spark.createDataFrame(
        [(1, [{"a": "1", "b": "2"}], {"tags": {"x": "1", "y": "2"}, "n": 1})],
        MAP_IN_CONTAINERS_SCHEMA,
    )
    merge_scd2(spark, table, first, 1, "crm")

    reordered = spark.createDataFrame(
        [(1, [{"b": "2", "a": "1"}], {"tags": {"y": "2", "x": "1"}, "n": 1})],
        MAP_IN_CONTAINERS_SCHEMA,
    )
    merge_scd2(spark, table, reordered, 2, "crm")
    assert spark.table(table.fqn).count() == 1  # only the map key order differs: no new version

    changed = spark.createDataFrame(
        [(1, [{"a": "1", "b": "2"}], {"tags": {"x": "1", "y": "3"}, "n": 1})],
        MAP_IN_CONTAINERS_SCHEMA,
    )
    merge_scd2(spark, table, changed, 3, "crm")
    assert spark.table(table.fqn).count() == 2


def test_scd1_distinguishes_a_null_struct_from_a_struct_of_nulls(spark):
    table = make_table("nested6", "scd1")
    merge_scd1(
        spark, table, spark.createDataFrame([(1, [], None)], MAP_IN_CONTAINERS_SCHEMA), 1, "crm"
    )

    nulls_inside = spark.createDataFrame(
        [(1, [], {"tags": None, "n": None})], MAP_IN_CONTAINERS_SCHEMA
    )
    merge_scd1(spark, table, nulls_inside, 2, "crm")
    assert rows(spark.table(table.fqn))[1]["_execution_id"] == 2


def test_scd1_updates_an_ignored_map_column_in_place(spark):
    table = make_table("nested7", "scd1", merge={"ignore_columns": ["params"]})
    merge_scd1(
        spark,
        table,
        spark.createDataFrame([(1, {"job": {"env": "dev"}})], NESTED_MAP_SCHEMA),
        1,
        "crm",
    )

    merge_scd1(
        spark,
        table,
        spark.createDataFrame([(1, {"job": {"env": "prd"}})], NESTED_MAP_SCHEMA),
        2,
        "crm",
    )

    written = rows(spark.table(table.fqn))[1]
    assert written["params"] == {"job": {"env": "prd"}}  # written in place
    assert written["_execution_id"] == 1  # audit untouched: only an ignored column changed


# ------------------------------------------------------ seed_unknown_member guards


def test_seed_unknown_member_is_a_no_op_when_the_table_does_not_ask_for_it(spark):
    table = make_table("unk_off", "scd1")
    merge_scd1(spark, table, spark.createDataFrame([(1, "a")], ["id", "name"]), 1, "crm")

    seed_unknown_member(spark, table, execution_id=1)

    assert spark.table(table.fqn).count() == 1


def test_seed_unknown_member_is_a_no_op_when_the_table_does_not_exist_yet(spark):
    table = make_table("unk_missing", "scd1", unknown_member=True)

    seed_unknown_member(spark, table, execution_id=1)

    assert not spark.catalog.tableExists(table.fqn)
