# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
# Install in editable mode (run once)
pip install -e .

# Run a package
python -m etl1 run example_package.yaml
python -m etl1 run example_package.yaml --step load_customers

# Validate config and show schema diffs (no data moved)
python -m etl1 validate example_package.yaml

# Reset a watermark so the next run does a full reload
python -m etl1 reset-watermark example_package.yaml --step load_customers
```

## Architecture

ETL1 is a config-driven ETL tool (YAML package files → SQL Server destinations). One YAML file = one package containing named steps. Steps declare `depends_on` lists; the orchestrator executes them in topological order.

### Data flow for one step

```
YAML config
  → config/loader.py          (Pydantic validation)
  → schema/inspector.py       (introspect source + dest schemas)
  → schema/comparator.py      (diff; classify new/missing/type-changed columns)
  → schema/ddl.py             (emit CREATE TABLE / ALTER TABLE if needed)
  → pipeline/reader.py        (build effective query, inject watermark)
  → connectors/*              (stream source in chunks)
  → pipeline/mapper.py        (rename columns per column_map, align to dest schema)
  → pipeline/writer.py        (bulk INSERT or MERGE into destination)
  → watermark/manager.py      (persist max watermark value after success)
  → audit/logger.py           (write rows_read/written/status to etl_audit)
```

### Key modules

| Path | Purpose |
|---|---|
| `etl1/config/models.py` | All Pydantic v2 models — single source of truth for config shape |
| `etl1/config/loader.py` | YAML load + semantic validation (connection refs, depends_on refs) |
| `etl1/connectors/factory.py` | Maps a connection config object → the correct connector instance |
| `etl1/connectors/sqlserver.py` | All SQL Server I/O: reads, bulk insert, MERGE, DDL, schema query |
| `etl1/schema/comparator.py` | Schema diff logic; distinguishes safe widenings from breaking changes |
| `etl1/pipeline/executor.py` | Per-step orchestration: schema → DDL → read/map/write → watermark |
| `etl1/orchestrator/dag.py` | Builds nx.DiGraph from depends_on; runs topological execution |
| `etl1/watermark/manager.py` | Reads/writes `etl_watermarks` table; builds SQL for `:watermark` injection |

### Load modes

| Mode | Behaviour |
|---|---|
| `full` | Truncate destination, bulk insert all source rows |
| `append` | INSERT only rows with watermark column > last run value |
| `upsert` | MERGE via temp table: update existing rows + insert new ones (requires `primary_key` + `watermark`) |

### Schema change behaviour (per step, independently configurable)

- `on_new_source_column`: `add` (ALTER TABLE ADD), `error`, `ignore`, `warn`
- `on_missing_source_column`: `error`, `warn` (dest col gets NULL), `ignore`
- `on_type_change`: `error` (default), `warn`/`ignore` (safe widenings apply DDL, unsafe mismatches are skipped with a warning)

### Infrastructure tables (auto-created on first run)

Both tables are created in the database pointed to by `package.audit_connection`:

- `etl_watermarks` — stores last watermark value per (package, step)
- `etl_audit` — one row per step execution with timings, row counts, and error messages

### Adding a new connector

1. Add a new config model in `etl1/config/models.py` (extend `ConnectorType` enum)
2. Implement `BaseConnector` in `etl1/connectors/`
3. Register it in `etl1/connectors/factory.py`
4. Add type inference if it's a file source (`etl1/connectors/type_inference.py`)
