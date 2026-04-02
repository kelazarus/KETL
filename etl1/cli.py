"""CLI entry point for ETL1."""

from __future__ import annotations

import logging
import sys

import click

from etl1.config import loader
from etl1.config.models import PackageConfig, SqlServerConnection
from etl1.connectors.sqlserver import SqlServerConnector
from etl1.orchestrator.dag import run_package
from etl1.pipeline.executor import StepResult, execute_step
from etl1.watermark.manager import WatermarkManager


def _setup_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        level=level,
    )


def _get_watermark_manager(pkg: PackageConfig) -> WatermarkManager | None:
    if not pkg.package.audit_connection:
        return None
    conn_cfg = pkg.resolved_connections.get(pkg.package.audit_connection)
    if not isinstance(conn_cfg, SqlServerConnection):
        return None
    return WatermarkManager(SqlServerConnector(conn_cfg), pkg.package.name)


def _get_audit_logger(pkg: PackageConfig):
    from etl1.audit.logger import AuditLogger

    if not pkg.package.audit_connection:
        return None
    conn_cfg = pkg.resolved_connections.get(pkg.package.audit_connection)
    if not isinstance(conn_cfg, SqlServerConnection):
        return None
    return AuditLogger(SqlServerConnector(conn_cfg), pkg.package.name)


@click.group()
def cli() -> None:
    """ETL1 — config-driven SQL Server ETL tool."""


@cli.command()
@click.argument("config_file", type=click.Path(exists=True))
@click.option("--step", "only_step", default=None, help="Run a single named step.")
@click.option("--verbose", "-v", is_flag=True, default=False)
def run(config_file: str, only_step: str | None, verbose: bool) -> None:
    """Run all steps in a package (or a single step with --step)."""
    _setup_logging(verbose)
    pkg = loader.load(config_file)
    wm_mgr = _get_watermark_manager(pkg)
    audit = _get_audit_logger(pkg)

    def step_runner(step) -> StepResult:
        started_at = None
        if audit:
            started_at = audit.log_step_start(step.name)
        result = execute_step(step, pkg, wm_mgr)
        if audit and started_at:
            audit.log_step_end(step.name, started_at, result)
        return result

    results = run_package(pkg, step_runner, only_step=only_step)

    _print_summary(results)
    failed = [r for r in results if r.status == "failed"]
    sys.exit(1 if failed else 0)


@cli.command()
@click.argument("config_file", type=click.Path(exists=True))
@click.option("--verbose", "-v", is_flag=True, default=False)
def validate(config_file: str, verbose: bool) -> None:
    """Validate a package config and show schema diffs — no data is moved."""
    _setup_logging(verbose)
    from etl1.schema import comparator, inspector

    pkg = loader.load(config_file)
    click.echo(f"Package '{pkg.package.name}' — {len(pkg.steps)} step(s)")

    all_ok = True
    for step in pkg.steps:
        click.echo(f"\nStep: {step.name}")
        try:
            src_schema = inspector.get_source_schema(step, pkg)
            dest_schema = inspector.get_dest_schema(step, pkg)

            if dest_schema is None:
                click.echo("  Destination table does not exist — will be created on run")
                continue

            diff = comparator.compare(src_schema, dest_schema, step.column_map)
            if diff.is_clean:
                click.echo("  Schema: OK (no changes detected)")
            else:
                for change in diff.changes:
                    click.echo(f"  [{change.kind.value}] {change.message}")
                all_ok = False
        except Exception as exc:
            click.echo(f"  ERROR: {exc}", err=True)
            all_ok = False

    sys.exit(0 if all_ok else 1)


@cli.command("reset-watermark")
@click.argument("config_file", type=click.Path(exists=True))
@click.option("--step", "step_name", required=True, help="Step name to reset.")
@click.option("--verbose", "-v", is_flag=True, default=False)
def reset_watermark(config_file: str, step_name: str, verbose: bool) -> None:
    """Clear the watermark for a step so the next run performs a full reload."""
    _setup_logging(verbose)
    pkg = loader.load(config_file)
    wm_mgr = _get_watermark_manager(pkg)
    if wm_mgr is None:
        click.echo(
            "ERROR: package.audit_connection must be set to a sqlserver connection "
            "to manage watermarks.",
            err=True,
        )
        sys.exit(1)

    wm_mgr.reset(step_name)
    click.echo(f"Watermark reset for step '{step_name}'. Next run will perform a full reload.")


# ---------------------------------------------------------------------------
# Summary printer
# ---------------------------------------------------------------------------


def _print_summary(results: list[StepResult]) -> None:
    click.echo("\n" + "=" * 60)
    click.echo("Run Summary")
    click.echo("=" * 60)
    for r in results:
        status_str = {
            "success": click.style("SUCCESS", fg="green"),
            "failed": click.style("FAILED", fg="red"),
            "skipped": click.style("SKIPPED", fg="yellow"),
        }.get(r.status, r.status)
        click.echo(
            f"  {r.step_name:<30} {status_str}  "
            f"read={r.rows_read:>8,}  written={r.rows_written:>8,}"
        )
        if r.error:
            click.echo(f"    {click.style(r.error, fg='red')}")
    click.echo("=" * 60)
