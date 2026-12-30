import pytest

from pipetree.config.errors import ConfigError
from pipetree.config.loader import validate_raw
from pipetree.model import PipelineConfig

FILTER = {"function": "security.customer_filter", "columns": ["partner_id"]}


def raw(table_filter=None, layer_filter=None) -> dict:
    table: dict = {"logic": "t.sql", "strategy": "replace"}
    if table_filter is not None:
        table["row_filter"] = table_filter
    layer: dict = {"tables": {"t": table}}
    if layer_filter is not None:
        layer["defaults"] = {"row_filter": layer_filter}
    return {"systems": {}, "gold": layer}


def test_a_table_declares_its_row_filter():
    config = raw(table_filter=FILTER)
    validate_raw(config)

    row_filter = PipelineConfig.from_validated_raw(config).tables["gold.t"].row_filter

    assert row_filter is not None
    assert (row_filter.function, row_filter.columns) == ("security.customer_filter", ["partner_id"])
    assert row_filter.on_missing_columns == "fail"


def test_a_layer_declares_the_filter_for_its_tables():
    config = raw(layer_filter={**FILTER, "on_missing_columns": "skip"})
    validate_raw(config)

    row_filter = PipelineConfig.from_validated_raw(config).tables["gold.t"].row_filter

    assert row_filter is not None and row_filter.on_missing_columns == "skip"


def test_none_switches_an_inherited_filter_off():
    config = raw(table_filter="none", layer_filter=FILTER)
    validate_raw(config)

    assert PipelineConfig.from_validated_raw(config).tables["gold.t"].row_filter is None


def test_without_a_row_filter_the_table_has_none():
    assert PipelineConfig.from_validated_raw(raw()).tables["gold.t"].row_filter is None


@pytest.mark.parametrize(
    ("row_filter", "path", "reason"),
    [
        ("customer_filter", "gold.tables.t.row_filter", "must be a mapping"),
        ({"columns": ["partner_id"]}, "gold.tables.t.row_filter.function", "Field required"),
        (
            {"function": "f", "columns": []},
            "gold.tables.t.row_filter.columns",
            "at least 1 item",
        ),
        (
            {**FILTER, "on_missing_columns": "ignore"},
            "gold.tables.t.row_filter.on_missing_columns",
            "'fail' or 'skip'",
        ),
        ({**FILTER, "mask": "x"}, "gold.tables.t.row_filter.mask", "Extra inputs"),
    ],
)
def test_a_malformed_row_filter_is_rejected_with_its_path(row_filter, path, reason):
    with pytest.raises(ConfigError) as exc:
        validate_raw(raw(table_filter=row_filter))

    assert exc.value.path == path
    assert reason in exc.value.reason
