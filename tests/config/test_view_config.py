import pytest

from pipetree.config.errors import ConfigError
from pipetree.config.loader import validate_raw
from pipetree.model import PipelineConfig

FILTER = {"function": "security.customer_filter", "columns": ["partner_id"]}


def raw(layer_defaults: dict | None = None, **table_keys) -> dict:
    table = {"logic": "v.sql", "strategy": "view", **table_keys}
    layer: dict = {"tables": {"v": table}}
    if layer_defaults is not None:
        layer["defaults"] = layer_defaults
    return {
        "systems": {"crm": {"type": "csv", "path": "a.csv"}},
        "gold": layer,
    }


def test_a_table_declares_a_view():
    config = raw(depends_on="auto", tags=["core"], comment="Current rows.")
    validate_raw(config)

    table = PipelineConfig.from_validated_raw(config).tables["gold.v"]

    assert table.strategy == "view"


def test_view_as_a_layer_default():
    config = raw(layer_defaults={"strategy": "view"})
    del config["gold"]["tables"]["v"]["strategy"]
    validate_raw(config)

    assert PipelineConfig.from_validated_raw(config).tables["gold.v"].strategy == "view"


@pytest.mark.parametrize(
    ("keys", "path", "reason"),
    [
        ({"logic": "v.py"}, "gold.tables.v.strategy", "needs a .sql logic file"),
        (
            {"unknown_member": True, "business_key": ["id"]},
            "gold.tables.v.unknown_member",
            "no rows to seed",
        ),
        ({"row_filter": FILTER}, "gold.tables.v.row_filter", "cannot carry a row filter"),
        ({"surrogate_key": "v_sid", "business_key": ["id"]}, "gold.tables.v.surrogate_key", "scd1"),
        ({"merge": {"snapshot": True}}, "gold.tables.v.merge.snapshot", "scd1"),
    ],
)
def test_what_a_view_cannot_have(keys, path, reason):
    with pytest.raises(ConfigError) as exc:
        validate_raw(raw(**keys))

    assert exc.value.path == path
    assert reason in exc.value.reason


def test_a_view_cannot_read_a_source():
    config = raw()
    config["gold"]["tables"]["v"] = {
        "source": {"system": "crm", "object": "account"},
        "strategy": "view",
    }

    with pytest.raises(ConfigError) as exc:
        validate_raw(config)

    assert exc.value.path == "gold.tables.v.strategy"


def test_an_inherited_row_filter_must_be_switched_off_on_the_view():
    with pytest.raises(ConfigError) as exc:
        validate_raw(raw(layer_defaults={"row_filter": FILTER}))
    assert exc.value.path == "gold.tables.v.row_filter"

    config = raw(layer_defaults={"row_filter": FILTER}, row_filter="none")
    validate_raw(config)
    assert PipelineConfig.from_validated_raw(config).tables["gold.v"].row_filter is None
