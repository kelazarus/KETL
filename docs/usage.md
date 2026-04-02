# ETL1 — Usage Guide

ETL1 is a config-driven Python ETL tool that moves data between SQL Server databases and/or flat files (CSV, JSON). It is controlled entirely through YAML package files — no GUI, no binary blobs, fully version-controllable.

---

## Installation

```bash
pip install -e .
```

Requires Python 3.11+ and the **ODBC Driver 17 for SQL Server** (or later) installed on the machine.

---

## Quick Start

1. Copy `example_package.yaml` and edit the connection strings.
2. Validate the config (no data is moved):
   ```bash
   python -m etl1 validate my_package.yaml
   ```
3. Run the package:
   ```bash
   python -m etl1 run my_package.yaml
   ```

---

## Package File Structure

A package file has three top-level sections: `package`, `connections`, and `steps`.

```yaml
package:
  name: my_etl            # used as a key in audit/watermark tables
  audit_connection: dw    # connection where etl_audit and etl_watermarks are written
                          # omit to disable audit logging and watermarks

connections:
  src:
    type: sqlserver
    server: MYSERVER
    database: SourceDB
    auth: windows         # windows (default) or sql
    # username: ...       # required only when auth: sql
    # password: ...
    # port: 1433          # default
    # driver: "ODBC Driver 17 for SQL Server"   # default

  dw:
    type: sqlserver
    server: DWSERVER
    database: DW
    auth: windows

  my_csv:
    type: csv
    path: C:\Data\input.csv
    delimiter: ","        # default
    encoding: utf-8       # default
    has_header: true      # default
    infer_rows: 1000      # rows sampled for type inference (default)

  my_json:
    type: json
    path: C:\Data\input.json
    format: array         # "array" (default) for [{...},...] or "lines" for NDJSON
    encoding: utf-8

steps:
  - name: load_customers
    # ... see Step Configuration below
```

---

## Step Configuration

```yaml
steps:
  - name: load_customers          # unique step name (used in depends_on + audit)

    source:
      connection: src             # key from connections section
      table: customers            # use table OR query, not both
      query: "SELECT id, name FROM customers WHERE modified > :watermark"
      # :watermark is replaced at runtime with the last known watermark value.
      # On the first run (no prior watermark) it substitutes the minimum sentinel
      # for the watermark type (e.g. 1900-01-01 for datetime).

    destination:
      connection: dw
      table: stg_customers        # created automatically if it doesn't exist

    mode: upsert                  # full | append | upsert  (default: full)

    primary_key: [customer_id]    # required for mode: upsert

    watermark:
      column: modified_date       # required for mode: append and mode: upsert
      type: datetime              # datetime (default) | date | integer

    schema:                       # all settings default to "error"
      on_new_source_column: add       # add | error | ignore | warn
      on_missing_source_column: warn  # error | warn | ignore
      on_type_change: error           # error | warn | ignore

    column_map:                   # optional: rename source columns on the way in
      src_col_name: dest_col_name

    depends_on: [other_step]      # list of step names that must succeed first

    chunk_size: 10000             # rows per read/write batch (default: 10000)
```

---

## Load Modes

### `full`
Truncates the destination table and bulk-inserts all source rows on every run.
Use this for small reference tables or when the source has no reliable timestamp.

```yaml
mode: full
# No primary_key or watermark needed.
```

### `append`
Reads only rows where the watermark column is greater than the last recorded value,
and inserts them. Does **not** update existing rows (use `upsert` if source rows can change).

```yaml
mode: append
watermark:
  column: created_at
  type: datetime
```

### `upsert`
Reads rows newer than the watermark, then MERGEs them into the destination:
existing rows (matched on `primary_key`) are updated, new rows are inserted.

```yaml
mode: upsert
primary_key: [order_id]
watermark:
  column: modified_date
  type: datetime
```

---

## Schema Management

When ETL1 runs a step it compares the source and destination schemas and takes action
based on three independent settings.

### `on_new_source_column`
A column exists in the source but not in the destination.

| Value | Behaviour |
|---|---|
| `error` | Terminate with an error message (default) |
| `add` | Execute `ALTER TABLE … ADD COLUMN` and continue |
| `warn` | Log a warning, skip the column |
| `ignore` | Silently skip the column |

### `on_missing_source_column`
A column exists in the destination but has no corresponding source column.

| Value | Behaviour |
|---|---|
| `error` | Terminate |
| `warn` | Log a warning, write NULL for that column (default) |
| `ignore` | Write NULL silently |

### `on_type_change`
The same-named column has different types in source and destination.

| Value | Behaviour |
|---|---|
| `error` | Terminate (default) |
| `warn` | Log a warning; apply DDL if the change is a safe widening (e.g. INT→BIGINT, VARCHAR(50)→VARCHAR(200)), otherwise skip |
| `ignore` | Apply DDL for safe widenings silently; skip unsafe mismatches |

Incompatible type changes (e.g. VARCHAR→INT, BIGINT→SMALLINT) are never applied
automatically — they always require manual intervention.

---

## Column Mapping

By default, source and destination columns are matched by name (case-insensitive).
Use `column_map` to override individual columns:

```yaml
column_map:
  CustomerID: customer_id       # rename CustomerID → customer_id
  Addr1: address_line_1
```

Source columns not mentioned in `column_map` pass through with their original names.

---

## Precedence Constraints

Steps run in the order required by their dependencies. If a step fails, all steps
that directly or transitively depend on it are skipped (not failed).

```yaml
steps:
  - name: load_dim_customers
    depends_on: []

  - name: load_dim_products
    depends_on: []

  - name: load_fact_orders       # only runs if both dims succeeded
    depends_on: [load_dim_customers, load_dim_products]
```

Circular dependencies are detected at startup and reported as an error.

---

## CLI Reference

### `run`
```
python -m etl1 run <config.yaml> [--step STEP_NAME] [-v]
```
Runs all steps (or a single step) and exits with code `0` on success, `1` if any step failed.

| Flag | Description |
|---|---|
| `--step NAME` | Run only the named step, ignoring `depends_on` |
| `-v` / `--verbose` | Enable DEBUG-level logging |

### `validate`
```
python -m etl1 validate <config.yaml> [-v]
```
Loads the config, connects to all sources and destinations, and reports any schema
differences. **No data is moved.** Exits `0` if all schemas are clean, `1` otherwise.

### `reset-watermark`
```
python -m etl1 reset-watermark <config.yaml> --step STEP_NAME
```
Clears the stored watermark for the named step. The next `run` will perform a full
reload from the beginning of time for that step.

---

## Infrastructure Tables

Both tables are created automatically in the database referenced by `audit_connection`
on the first run. To disable them, omit `audit_connection` from the package config.

### `etl_watermarks`
Stores the high-water mark for each incremental step.

| Column | Type | Description |
|---|---|---|
| `package_name` | VARCHAR(200) | From `package.name` |
| `step_name` | VARCHAR(200) | Step name |
| `watermark_col` | VARCHAR(200) | Watermark column name |
| `last_value` | SQL_VARIANT | Last seen value |
| `last_run` | DATETIME2 | UTC timestamp of last successful run |

### `etl_audit`
One row per step execution.

| Column | Type | Description |
|---|---|---|
| `run_id` | UNIQUEIDENTIFIER | UUID for the execution |
| `package_name` | VARCHAR(200) | From `package.name` |
| `step_name` | VARCHAR(200) | Step name |
| `started_at` | DATETIME2 | UTC start time |
| `finished_at` | DATETIME2 | UTC end time |
| `rows_read` | BIGINT | Rows read from source |
| `rows_written` | BIGINT | Rows inserted/updated in destination |
| `status` | VARCHAR(20) | `success`, `failed`, or `skipped` |
| `error_msg` | NVARCHAR(MAX) | Error detail if status = `failed` |

---

## Secrets and Credentials

Connection passwords are currently stored as plain text in the YAML file.
**Do not commit package files containing passwords to source control.**

Recommended practice: use Windows Authentication (`auth: windows`) wherever possible.
For SQL auth, consider substituting credentials from environment variables in a
wrapper script before passing the config to ETL1.

---

## Extending ETL1

### Adding a new source connector

1. Add a config model in `etl1/config/models.py` (add to `ConnectorType` enum and create a new `*Connection` model).
2. Implement `BaseConnector` (`etl1/connectors/base.py`) in a new file under `etl1/connectors/`.
3. Register it in `etl1/connectors/factory.py`.
4. If it is a file-based source, add type inference mapping in `etl1/connectors/type_inference.py`.
