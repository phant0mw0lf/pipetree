---
title: Notes and run log
description: What a note is, the graph badge, the digest and the run log columns.
sidebar:
  order: 5
slug: next/concepts/notes-and-run-log
---

```text
Run 261010132021461: FAILED (exit code 1)
  succeeded          bronze.customer     attempts=1 3120ms  notes: 2 duplicate row(s) dropped
  succeeded          bronze.employee     attempts=1 2987ms  notes: 1 NULL-key row(s) dropped
  succeeded          bronze.orders       attempts=1 3011ms  notes: schema: added: channel (string)
  failed             gold.dim_customer   attempts=1 412ms  AnalysisException: ...
  upstream_failed    gold.fact_sales     attempts=0 0ms
```

A **note** records something a merge changed without failing. The table still succeeds. These are the kinds:

| Note | When |
| --- | --- |
| `n duplicate row(s) dropped` | A batch had several rows for one key. Only the one with the highest `sequence_by` stays. With no `sequence_by` the winner is arbitrary, and the log says so. |
| `n NULL-key row(s) dropped` | scd1 and scd2, and a table with `unknown_member` of any strategy, drop rows with a NULL business key. See [Merge options](../../merge/merge-options/#null-business-keys). |
| `snapshot: n key(s) not in the source were deleted` | A `merge.snapshot` batch did not have these active keys, so they were deleted. See [Snapshot merge](../../merge/snapshot/). |
| `input not refreshed: <table>` | The table ran while a table it reads did not, in a partial run. See [Tags](../tags/#inputs-that-are-not-refreshed). |
| `schema: ...` | The source schema differs from the table: added, removed or retyped columns, or a nullable source column for a NOT NULL table column (a source column that cannot be NULL, such as a literal, is no difference). What happens depends on `schema_policy`. |
| `row filter set: <function>` | The table's declared `row_filter` was missing or a different one and had to be set before the write. See [Databricks](../../guides/databricks/#row-filters). |
| `comment set: ...` | The table comment (`table`) or the named column comments differed from the config and were set. See [Descriptions](../yaml-structure/#descriptions). |
| `comment skipped, no such column: ...` | `columns` describes a column the table does not have. |
| `comments not set: ...` | The engine refused a comment, for example for lack of permission. The data is written. |

Each note is also a `WARNING` log line. In the graph the table gets an amber badge, its hover text lists the notes and the end-of-run digest gets a `notes` column. See the [example](../../getting-started/with-problems/).

A failed run can also be mailed with all notes of every table. See [Notifications](../../guides/notifications/).

## Schema policy

| `schema_policy` | On drift |
| --- | --- |
| `evolve` (default) | Safe numeric widening is applied, new columns are added, removed columns are kept. |
| `fail` | The table fails before anything is written. |
| `ignore` | Only the columns already in the table are written. |

It applies to scd1 and scd2. `replace` takes whatever the source says. `append` does not enforce a policy. Every non-empty diff is recorded as a note.

A column that `evolve` adds is filled in the run that adds it: for every key in the batch whose source value is not NULL. A row with no other change is written in place, without touching its audit columns and, in scd2, without a new version, because the column had no earlier value. A key the batch does not contain keeps NULL; to fill those too, reload the table with `init`.

## Run log

One row per table and run, in `_meta.pipeline_run_log` when the `DeltaRunLogWriter` is used. The `pipetree run` command and `run_pipeline` keep the rows in memory unless you pass `run_log_writer`.

| Column | Meaning |
| --- | --- |
| `_execution_id` | Run id, a UTC timestamp number. Re-writing the same id replaces its rows. |
| `table_fqn`, `layer`, `strategy` | Which table |
| `status` | `succeeded`, `retried→succeeded`, `failed`, `upstream_failed`, `skipped` |
| `attempts` | Tries, 0 for `upstream_failed` |
| `started_at`, `ended_at`, `duration_ms` | Timing |
| `rows_written` | Rows written, where the strategy reports it |
| `duplicates_dropped` | Rows dropped by the batch dedupe |
| `schema_changes` | List of schema differences |
| `error_type`, `error_message` | For `failed` |
| `null_keys_dropped` | Rows dropped for a NULL key |
| `run_tags` | The tags requested with `--tag` for this run, an empty list when none |
| `snapshot_deleted` | Keys deleted because a `merge.snapshot` batch did not have them |

A run log written before `null_keys_dropped`, `run_tags` or `snapshot_deleted` existed gains the column on the next write.
