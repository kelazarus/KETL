"""DAG orchestrator: topological sort and sequential execution with failure propagation."""

from __future__ import annotations

import logging
from typing import Callable

import networkx as nx

from etl1.config.models import PackageConfig, StepConfig
from etl1.pipeline.executor import StepResult

logger = logging.getLogger(__name__)


def build_dag(steps: list[StepConfig]) -> nx.DiGraph:
    """Build a directed graph from step depends_on declarations.

    Raises:
        ValueError: if a dependency cycle is detected.
    """
    g = nx.DiGraph()
    for step in steps:
        g.add_node(step.name)
    for step in steps:
        for dep in step.depends_on:
            g.add_edge(dep, step.name)  # dep → step (dep must run first)

    if not nx.is_directed_acyclic_graph(g):
        cycles = list(nx.simple_cycles(g))
        raise ValueError(f"Circular dependency detected in step config: {cycles}")

    return g


def run_package(
    pkg: PackageConfig,
    step_runner: Callable[[StepConfig], StepResult],
    only_step: str | None = None,
) -> list[StepResult]:
    """Execute all steps (or a single step) in dependency order.

    Args:
        pkg: Fully loaded package config.
        step_runner: Callable that executes one step and returns a StepResult.
        only_step: If set, run only this step (ignoring depends_on).

    Returns:
        List of StepResult in execution order.
    """
    step_map = {s.name: s for s in pkg.steps}

    if only_step:
        if only_step not in step_map:
            raise ValueError(
                f"Step '{only_step}' not found. Available steps: {sorted(step_map)}"
            )
        result = step_runner(step_map[only_step])
        return [result]

    dag = build_dag(pkg.steps)
    execution_order = list(nx.topological_sort(dag))

    failed: set[str] = set()
    results: list[StepResult] = []

    for step_name in execution_order:
        step = step_map[step_name]

        # Check if any dependency failed
        blocked_by = [dep for dep in step.depends_on if dep in failed]
        if blocked_by:
            logger.warning(
                "[%s] Skipping — upstream steps failed: %s", step_name, blocked_by
            )
            results.append(
                StepResult(
                    step_name=step_name,
                    rows_read=0,
                    rows_written=0,
                    status="skipped",
                    error=f"Upstream steps failed: {blocked_by}",
                )
            )
            failed.add(step_name)
            continue

        result = step_runner(step)
        results.append(result)

        if result.status == "failed":
            failed.add(step_name)

    return results
