"""Shared pytest fixtures for DataPipe unit, integration, and acceptance tests."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from tests.harness import (
    CliRunResult,
    CountingIterator,
    FakeSource,
    SpyReporter,
    SpySink,
    copy_scenario_to,
    run_datapipe_cli,
)


@pytest.fixture(scope="session")
def repo_root() -> Path:
    """Return the repository root path (read-only reference for golden inputs)."""
    return Path(__file__).resolve().parent.parent


@pytest.fixture(scope="session")
def examples_dir(repo_root: Path) -> Path:
    """Return the repository ``examples/`` directory (must never be written to)."""
    return repo_root / "examples"


@pytest.fixture
def counting_iterator() -> Callable[[Iterable[object]], CountingIterator[object]]:
    """Factory fixture returning an instrumented ``CountingIterator``."""

    def _make(iterable: Iterable[object]) -> CountingIterator[object]:
        return CountingIterator(iterable)

    return _make


@pytest.fixture
def spy_reporter() -> SpyReporter:
    """Provide a fresh per-test ``SpyReporter`` instance."""
    return SpyReporter()


@pytest.fixture
def fake_source_factory() -> type[FakeSource[Any]]:
    """Provide the ``FakeSource`` class for constructing isolated source spies."""
    return FakeSource


@pytest.fixture
def spy_sink_factory() -> type[SpySink]:
    """Provide the ``SpySink`` class for constructing isolated sink spies."""
    return SpySink


@pytest.fixture
def scenario_copy(
    examples_dir: Path, tmp_path: Path
) -> Callable[[str], Path]:
    """Copy a golden scenario directory into ``tmp_path`` so golden files stay untouched."""

    def _copy(name: str) -> Path:
        return copy_scenario_to(name, tmp_path, examples_root=examples_dir)

    return _copy


@pytest.fixture
def run_cli(
    tmp_path: Path,
) -> Callable[..., CliRunResult]:
    """Run ``python -m datapipe`` in a subprocess, defaulting to an isolated CWD."""

    def _run(
        args: Sequence[str | Path],
        *,
        cwd: Path | None = None,
        env: Mapping[str, str] | None = None,
        timeout: float = 30.0,
    ) -> CliRunResult:
        run_cwd = cwd if cwd is not None else tmp_path
        return run_datapipe_cli(args, cwd=run_cwd, env=env, timeout=timeout)

    return _run
