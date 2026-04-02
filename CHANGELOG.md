# Changelog

All notable changes to ETL1 are documented here.

## [0.1.0] — 2026-04-02

### Added
- Initial release of ETL1, a config-driven Python ETL tool modelled on SSIS concepts.
- YAML package files define connections and steps; one file = one package.
- **Connectors**: SQL Server (pyodbc + `fast_executemany`), CSV (pandas), JSON (array and NDJSON formats).
- **Load modes**: `full` (truncate + bulk insert), `append` (watermark-filtered INSERT), `upsert` (SQL Server MERGE via temp table).
- **Schema management**: automatic destination table creation; configurable handling of new columns (`add`/`error`/`ignore`/`warn`), missing columns, and type changes; safe type widening (e.g. INT→BIGINT) applied automatically.
- **Incremental loads**: watermark state persisted to `etl_watermarks` table in the audit database; `:watermark` placeholder injected into source queries at runtime.
- **Precedence constraints**: `depends_on` lists in step config build a DAG; failed steps cause downstream dependents to be skipped.
- **Audit logging**: per-step run metadata (timings, row counts, status, error messages) written to `etl_audit` table.
- **CLI**: `run`, `validate`, and `reset-watermark` commands via `python -m etl1` or the `etl1` script.
- Column name mapping overrides via `column_map` config; defaults to name-based matching.
- Chunk-based streaming reads (default 10,000 rows) to avoid memory exhaustion on large tables.
