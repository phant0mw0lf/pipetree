---
title: YAML structure
description: Systems, layers and tables, defaults and secrets.
sidebar:
  order: 1
---

```yaml validate
defaults:
  schema_policy: evolve

systems:
  hr_sql:
    type: sqlserver
    host: { secret: hr-sql-host }
    database: hr
    auth:
      mode: password
      user: { secret: hr-sql-user }
      password: { secret: hr-sql-password }

bronze:
  tables:
    employee:
      source: { system: hr_sql, object: dbo.Employee }
      business_key: [employee_id]
      strategy: scd1

silver:
  tables:
    employee_clean:
      logic: notebooks/silver/employee_clean.sql
      business_key: [employee_id]
      strategy: replace
      depends_on: auto
```

Three kinds of top-level keys:

- `defaults`: values for every table: `schema_policy` (`evolve`, `fail`, `ignore`) and a `table` block, see [Table defaults](#table-defaults).
- `systems`: where data comes from. `type` picks the reader, the other keys go to it. See the [YAML reference](../../reference/yaml/).
- Every other key is a **layer** with a `tables` map. The layer is a namespace and the default schema of its tables (`bronze.customer`). It is not an execution barrier: order comes from the [dependency tree](../dependency-tree/).

A table has either a `source` (a system and an object) or a `logic` file (`.sql` or `.py`, path relative to the config), never both. `strategy` is required: [`replace`](../../merge/replace/), [`append`](../../merge/append/), [`scd1`](../../merge/scd1/), [`scd2`](../../merge/scd2/) or [`view`](../../merge/view/), which writes nothing and creates the logic file as a view. A bare table name works in `depends_on` and `--select` as long as only one table has it.

## Table defaults

What most tables of a pipeline or of a layer have in common is written once: under `defaults.table` for every table, under a layer's `defaults` for the tables of that layer.

```yaml validate
defaults:
  table:
    depends_on: auto

systems:
  crm:
    type: csv
    path: landing/crm/account.csv

bronze:
  defaults:
    strategy: scd1
    tags: [crm]
  tables:
    customer:
      source: { system: crm, object: account }
      business_key: [accountid]

gold:
  defaults:
    strategy: replace
  tables:
    dim_customer:
      logic: logic/dim_customer.sql
    dim_customer_history:
      logic: logic/dim_customer_history.sql
      strategy: scd2
      business_key: [accountid]
```

- The keys are `strategy`, `depends_on`, `tags`, `merge` and `schema_policy`. Keys that describe one table (`source`, `logic`, `business_key`, ...) are not defaults.
- The closer block wins: the table over its layer, the layer over `defaults.table`.
- A value replaces the inherited one. `tags` are replaced too, not appended, so the tags of a table can be read off its own entry. Only `merge` is combined key by key.
- A `depends_on` default reaches tables with a `logic` file only; a source table reads a system, not other tables.
- A value is checked on the table it reaches, so an error names that table.

## Descriptions

A table can carry its description, and one per column. They are written to the catalog as the table comment and the column comments, where Catalog Explorer, a SQL endpoint or an assistant that reads the catalog shows them next to the data.

```yaml validate
systems:
  crm:
    type: csv
    path: landing/crm/account.csv

bronze:
  tables:
    customer:
      source: { system: crm, object: account }
      business_key: [accountid]
      strategy: scd1
      comment: CRM accounts as delivered, one row per account id.
      columns:
        accountid: CRM account id, the business key.
        name: Display name at the time of the extract.
```

- **When they are set.** Column comments are part of the write when the run creates or overwrites the table. After the write, pipetree compares the table with the config and sets only what differs, so a table that already says what the config says gets no extra commit.
- **`replace` keeps them.** An overwrite replaces the schema of a table, and with it every column comment that was set from outside. Declared comments are written again with each overwrite.
- **Leaving a key out leaves the comment alone.** pipetree does not remove a comment, also not one it set earlier.
- **A column the table does not have** is a [note](../notes-and-run-log/), not an error. So is a comment that cannot be set, for example for lack of permission: the load stands.
- **Audit columns** (`_inserted_at`, `_execution_id`, ...) are described by pipetree when it creates a table. They cannot be listed under `columns`, and an existing table is not altered for them.
- `comment` and `columns` describe one table, so they are not [table defaults](#table-defaults).

## Secrets

Any system value can be `{ secret: name }`. The platform resolves it at run time, so the YAML is the same everywhere:

| Platform | Resolved from |
| --- | --- |
| Local | environment variable: the name upper-cased, `-` and space replaced by `_` (`hr-sql-host` is `HR_SQL_HOST`) |
| Databricks | Key Vault, read with a Unity Catalog service credential, or a resolver you pass in |
| Fabric | `notebookutils.credentials` (Key Vault) |

## Validate

`pipetree validate --config pipeline.yaml` checks the structure and rules without running anything. Errors name the key path, for example `silver.tables.orders.merge.delete_mode: ...`.
