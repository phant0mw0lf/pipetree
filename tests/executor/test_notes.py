from pipetree.executor.events import ProgressStatus, TableEvent
from pipetree.executor.notes import notes_for
from pipetree.executor.status import TableResult, TableStatus


def test_nothing_to_note_gives_an_empty_list():
    assert notes_for({}) == []
    assert notes_for({"rows_written": 5}) == []


def test_zero_counts_and_empty_changes_produce_nothing():
    assert notes_for({"duplicates_dropped": 0, "null_keys_dropped": 0, "schema_changes": []}) == []
    assert notes_for({"duplicates_dropped": None, "schema_changes": None}) == []
    assert notes_for({"snapshot_deleted": 0}) == []


def test_each_kind_has_its_own_wording():
    assert notes_for({"duplicates_dropped": 3}) == ["3 duplicate row(s) dropped"]
    assert notes_for({"null_keys_dropped": 2}) == ["2 NULL-key row(s) dropped"]
    assert notes_for({"snapshot_deleted": 5}) == [
        "snapshot: 5 key(s) not in the source were deleted"
    ]
    assert notes_for({"schema_changes": ["added: email"]}) == ["schema: added: email"]


def test_order_is_duplicates_then_null_keys_then_snapshot_then_each_schema_change():
    details = {
        "schema_changes": ["added: a", "widened: b"],
        "snapshot_deleted": 2,
        "null_keys_dropped": 1,
        "duplicates_dropped": 4,
    }

    assert notes_for(details) == [
        "4 duplicate row(s) dropped",
        "1 NULL-key row(s) dropped",
        "snapshot: 2 key(s) not in the source were deleted",
        "schema: added: a",
        "schema: widened: b",
    ]


def _result(details):
    return TableResult("bronze.a", TableStatus.SUCCEEDED, 1, 1, 2, 5, details=details)


def test_table_result_notes_are_computed_from_details():
    assert _result({"duplicates_dropped": 2}).notes == ["2 duplicate row(s) dropped"]
    assert _result({}).notes == []


def test_table_event_from_result_carries_the_notes():
    event = TableEvent.from_result(_result({"duplicates_dropped": 2, "null_keys_dropped": 1}))

    assert event.status == ProgressStatus.SUCCEEDED
    assert event.notes == ("2 duplicate row(s) dropped", "1 NULL-key row(s) dropped")


def test_table_event_notes_default_to_empty():
    assert TableEvent("bronze.a", ProgressStatus.RUNNING, 1).notes == ()


def test_an_input_that_was_not_refreshed_is_one_note_per_parent():
    notes = notes_for({"inputs_not_refreshed": ["bronze.a", "bronze.b"]})

    assert notes == ["input not refreshed: bronze.a", "input not refreshed: bronze.b"]


def test_input_notes_come_after_the_merge_notes():
    notes = notes_for({"duplicates_dropped": 1, "inputs_not_refreshed": ["bronze.a"]})

    assert notes == ["1 duplicate row(s) dropped", "input not refreshed: bronze.a"]


def test_no_unrefreshed_inputs_adds_nothing():
    assert notes_for({"inputs_not_refreshed": []}) == []
    assert notes_for({"inputs_not_refreshed": None}) == []


def test_a_row_filter_that_had_to_be_set_is_noted():
    assert notes_for({"row_filter_set": "security.customer_filter"}) == [
        "row filter set: security.customer_filter"
    ]


def test_comments_that_were_set_skipped_or_refused_are_noted():
    assert notes_for({"comments_set": ["table", "name"]}) == ["comment set: table, name"]
    assert notes_for({"comments_skipped": ["nmae"]}) == ["comment skipped, no such column: nmae"]
    assert notes_for({"comments_failed": "PermissionError: no MODIFY"}) == [
        "comments not set: PermissionError: no MODIFY"
    ]
