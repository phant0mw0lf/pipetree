from pathlib import Path

import pytest

from pipetree.config.errors import ConfigError
from pipetree.config.loader import load_config, validate_raw
from pipetree.model import PipelineConfig, resolve_table_defaults

CONFIG = """
defaults:
  table:
    depends_on: auto
    tags: [nightly]
    merge: { delete_mode: ignore }

systems:
  crm: { type: csv, path: landing/crm.csv }

bronze:
  defaults:
    strategy: scd1
    merge: { sequence_by: [modified_on] }
  tables:
    customer:
      source: { system: crm, object: account }
      business_key: [accountid]
    contact:
      source: { system: crm, object: contact }
      business_key: [contactid]
      strategy: scd2
      tags: [crm]
      merge: { delete_mode: soft }

gold:
  defaults: { strategy: replace }
  tables:
    dim_customer:
      logic: logic/dim_customer.sql
    dim_date:
      logic: logic/dim_date.sql
      depends_on: []
"""


def load(tmp_path: Path, text: str = CONFIG) -> PipelineConfig:
    path = tmp_path / "pipeline.yaml"
    path.write_text(text)
    return PipelineConfig.from_validated_raw(load_config(path))


def test_a_table_takes_what_it_does_not_set_from_its_layer_then_from_the_pipeline(tmp_path: Path):
    tables = load(tmp_path).tables

    customer = tables["bronze.customer"]
    assert customer.strategy == "scd1"
    assert customer.tags == ["nightly"]
    assert customer.merge.sequence_by == ["modified_on"]
    assert customer.merge.delete_mode == "ignore"
    assert tables["gold.dim_customer"].strategy == "replace"
    assert tables["gold.dim_customer"].depends_on == "auto"


def test_the_table_wins_and_merge_is_combined_key_by_key(tmp_path: Path):
    contact = load(tmp_path).tables["bronze.contact"]

    assert contact.strategy == "scd2"
    assert contact.tags == ["crm"]  # replaced, not appended
    assert contact.merge.delete_mode == "soft"
    assert contact.merge.sequence_by == ["modified_on"]
    assert load(tmp_path).tables["gold.dim_date"].depends_on == []


def test_a_depends_on_default_does_not_reach_a_source_table(tmp_path: Path):
    assert load(tmp_path).tables["bronze.customer"].depends_on == []


def test_the_loaded_raw_config_carries_the_resolved_tables(tmp_path: Path):
    path = tmp_path / "pipeline.yaml"
    path.write_text(CONFIG)

    raw = load_config(path)

    assert raw["bronze"]["tables"]["customer"]["strategy"] == "scd1"
    assert raw["bronze"]["defaults"] == {
        "strategy": "scd1",
        "merge": {"sequence_by": ["modified_on"]},
    }


def test_resolving_twice_changes_nothing_and_leaves_the_input_alone():
    raw = {
        "defaults": {"table": {"tags": ["a"]}},
        "systems": {},
        "silver": {"defaults": {"strategy": "replace"}, "tables": {"t": {"logic": "t.sql"}}},
    }

    once = resolve_table_defaults(raw)

    assert resolve_table_defaults(once) == once
    assert raw["silver"]["tables"]["t"] == {"logic": "t.sql"}
    assert once["silver"]["tables"]["t"] == {"tags": ["a"], "strategy": "replace", "logic": "t.sql"}


def test_a_model_built_from_an_unresolved_raw_config_applies_the_defaults():
    raw = {
        "systems": {},
        "silver": {"defaults": {"strategy": "replace"}, "tables": {"t": {"logic": "t.sql"}}},
    }

    assert PipelineConfig.from_validated_raw(raw).tables["silver.t"].strategy == "replace"


def test_without_a_strategy_anywhere_the_table_is_rejected():
    raw = {"systems": {}, "silver": {"tables": {"t": {"logic": "t.sql"}}}}

    with pytest.raises(ConfigError) as exc:
        validate_raw(raw)

    assert exc.value.path == "silver.tables.t.strategy"


@pytest.mark.parametrize(
    ("raw", "path", "reason"),
    [
        (
            {"defaults": {"table": {"logic": "x.sql"}}, "systems": {}},
            "defaults.table.logic",
            "unknown key 'logic'",
        ),
        (
            {"systems": {}, "silver": {"defaults": {"stratgy": "replace"}, "tables": {}}},
            "silver.defaults.stratgy",
            "did you mean 'strategy'?",
        ),
        (
            {"defaults": {"table": ["replace"]}, "systems": {}},
            "defaults.table",
            "must be a mapping",
        ),
        (
            {"systems": {}, "silver": {"defaults": "replace", "tables": {}}},
            "silver.defaults",
            "must be a mapping",
        ),
        (
            {"systems": {}, "silver": {"tabels": {}, "tables": {}}},
            "silver.tabels",
            "did you mean 'tables'?",
        ),
    ],
)
def test_a_defaults_block_takes_only_keys_for_more_than_one_table(raw, path, reason):
    with pytest.raises(ConfigError) as exc:
        validate_raw(raw)

    assert exc.value.path == path
    assert reason in exc.value.reason


def test_a_value_from_a_defaults_block_is_checked_on_the_table_it_reaches():
    raw = {
        "systems": {},
        "silver": {"defaults": {"strategy": "upsert"}, "tables": {"t": {"logic": "t.sql"}}},
    }

    with pytest.raises(ConfigError) as exc:
        validate_raw(raw)

    assert exc.value.path == "silver.tables.t.strategy"


def test_blocks_that_are_not_mappings_are_left_for_the_loader_to_reject():
    raw = {"defaults": None, "systems": {}, "silver": ["t"], "gold": {"tables": {"t": "x"}}}

    assert resolve_table_defaults(raw) == raw
