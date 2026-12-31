"""Notes: what a merge quietly changed, and what a partial run left out.

A merge that drops duplicate rows, drops NULL-key rows, deletes the keys a
`merge.snapshot` batch no longer has, adapts to schema drift, has to set
the table's row filter or its comments still succeeds - so the fact is easy
to miss. `notes_for` turns the details a
table's run produced into short strings every surface can show
(console digest, graph badge, live view) without each re-deriving the
wording. A table that ran while a direct parent did not (a `--select` or
`--tag` run) is noted too. Pure: no Spark, no logging.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def notes_for(details: Mapping[str, Any]) -> list[str]:
    notes: list[str] = []
    if (duplicates := details.get("duplicates_dropped") or 0) > 0:
        notes.append(f"{duplicates} duplicate row(s) dropped")
    if (null_keys := details.get("null_keys_dropped") or 0) > 0:
        notes.append(f"{null_keys} NULL-key row(s) dropped")
    if (snapshot_deleted := details.get("snapshot_deleted") or 0) > 0:
        notes.append(f"snapshot: {snapshot_deleted} key(s) not in the source were deleted")
    notes.extend(f"schema: {change}" for change in details.get("schema_changes") or ())
    if row_filter := details.get("row_filter_set"):
        notes.append(f"row filter set: {row_filter}")
    if comments_set := details.get("comments_set"):
        notes.append(f"comment set: {', '.join(comments_set)}")
    if comments_skipped := details.get("comments_skipped"):
        notes.append(f"comment skipped, no such column: {', '.join(comments_skipped)}")
    if comments_failed := details.get("comments_failed"):
        notes.append(f"comments not set: {comments_failed}")
    notes.extend(
        f"input not refreshed: {parent}" for parent in details.get("inputs_not_refreshed") or ()
    )
    return notes
