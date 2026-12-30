import pytest

from pipetree.config.errors import ConfigError
from pipetree.config.loader import validate_raw
from pipetree.model import PipelineConfig


def raw(**table_keys) -> dict:
    return {
        "systems": {},
        "gold": {"tables": {"t": {"logic": "t.sql", "strategy": "replace", **table_keys}}},
    }


def test_a_table_declares_its_comment_and_column_comments():
    config = raw(comment="  Orders,\n  one row per order.\n", columns={"id": " The order id. "})
    validate_raw(config)

    table = PipelineConfig.from_validated_raw(config).tables["gold.t"]

    assert table.comment == "Orders,\n  one row per order."
    assert table.columns == {"id": "The order id."}


def test_no_comment_is_the_default():
    config = raw()
    validate_raw(config)

    table = PipelineConfig.from_validated_raw(config).tables["gold.t"]

    assert table.comment is None and table.columns == {}


@pytest.mark.parametrize(
    ("keys", "path", "reason"),
    [
        ({"comment": ""}, "gold.tables.t.comment", "non-empty text"),
        ({"comment": 5}, "gold.tables.t.comment", "non-empty text"),
        ({"columns": ["id"]}, "gold.tables.t.columns", "mapping of column name"),
        ({"columns": {"id": "  "}}, "gold.tables.t.columns.id", "non-empty text"),
        ({"columns": {1: "x"}}, "gold.tables.t.columns", "not a column name"),
        (
            {"columns": {"_execution_id": "x"}},
            "gold.tables.t.columns._execution_id",
            "audit column",
        ),
        ({"columns": {"id": "x", "ID": "y"}}, "gold.tables.t.columns.ID", "listed twice"),
    ],
)
def test_a_malformed_comment_is_rejected(keys, path, reason):
    with pytest.raises(ConfigError) as exc:
        validate_raw(raw(**keys))

    assert exc.value.path == path
    assert reason in exc.value.reason


def test_a_comment_is_not_a_default_for_many_tables():
    config = raw()
    config["gold"]["defaults"] = {"comment": "Same for all."}

    with pytest.raises(ConfigError) as exc:
        validate_raw(config)

    assert exc.value.path == "gold.defaults.comment"
