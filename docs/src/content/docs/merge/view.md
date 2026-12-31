---
title: view
description: Create the logic file as a view. Nothing is written.
sidebar:
  order: 7
---

```yaml validate
gold:
  tables:
    dim_date:
      logic: notebooks/gold/dim_date.sql
      strategy: replace
    dim_date_current:
      logic: notebooks/gold/dim_date_current.sql
      strategy: view
      depends_on: auto
      comment: The calendar with the flags that depend on today.
```

Every run creates the view again from the query in the logic file (`CREATE OR REPLACE VIEW`). No rows are written: the view shows what the tables it reads hold at the moment it is queried.

Use it where a table would be wrong or wasteful:

- **Columns that depend on the clock.** A flag such as "is the latest complete month" is frozen in a table at load time. If the pipeline does not run on the day the answer changes, every reader sees the old one. In a view it is computed when it is read.
- **Thin layers.** A table that only renames or selects columns of the table below it is a copy that has to be written and kept in step.

Keep a table where the query is expensive and read often: a view runs its query on every read.

| Topic | Rule |
| --- | --- |
| Logic | A `.sql` file. A `source` or a `.py` file is rejected: the view is created from the query text. |
| Order | A view takes its place in the [dependency tree](../../concepts/dependency-tree/) like a table, and a table can read from it. |
| Audit columns | None of its own. It shows those of a table only if the query selects them. |
| `merge`, `schema_policy`, `--init` | Not used. |
| `unknown_member`, `surrogate_key` | Rejected: a view has no rows. |
| `row_filter` | Rejected, see below. |
| `comment`, `columns` | Written with the view. A column the query does not return is a [note](../../concepts/notes-and-run-log/). |
| Run log | `rows_written` is empty. |

## Row filters

A view cannot carry a row filter. It shows what the tables it reads let through: a view over a filtered table is filtered, a view over an unfiltered table is not.

So a `row_filter` that reaches a view is an error, also when it comes from a [defaults block](../../concepts/yaml-structure/#table-defaults). In a layer whose tables are filtered by default, the view has to say that it is not:

```yaml
gold:
  defaults:
    row_filter: { function: security.customer_filter, columns: [partner_id] }
  tables:
    dim_date_current:
      logic: notebooks/gold/dim_date_current.sql
      strategy: view
      row_filter: none
```

Check what such a view reads. If readers may see the layer of the view but not the layer below it, a view over an unfiltered table there opens rows the filter was meant to hide.

## Table or view, not both in turn

A name does not change kind by itself. If a table exists where the view should be, or a view where a table should be written, the table fails and says so. pipetree drops neither: drop the old object yourself, or use another name.
