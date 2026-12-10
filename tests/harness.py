"""Shared non-mutating test harness and instrumentation helpers for DataPipe tests.

This module intentionally avoids importing ``datapipe`` internals so it can be
used cleanly across unit, integration, and acceptance tests without duplicating
production models, registries, sources, or sinks.
"""

from __future__ import annotations

import csv
import json
import os
import shutil
import subprocess
import sys
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Generic, TypeVar

T = TypeVar("T")


@dataclass(frozen=True)
class RaiseOnNext:
    """Marker instructing FakeSource to raise ``error`` directly on ``next()``.

    Used to simulate an unhandled upstream error (e.g., ``InputError`` or an
    unhandled upstream ``DataError`` in L08 case 2), distinct from a real
    source handling its own malformed raw row before ``yield``.
    """

    error: BaseException


class CountingIterator(Generic[T]):
    """Iterator wrapper recording ``next`` pulls, yielded values, and ``close``.

    Upstream exceptions propagate directly without being converted or recorded
    as local operation errors.
    """

    def __init__(self, iterable: Iterable[T]) -> None:
        self._iterator: Iterator[T] = iter(iterable)
        self.next_count: int = 0
        self.yielded_items: list[T] = []
        self.upstream_errors: list[BaseException] = []
        self.exhausted: bool = False
        self.close_count: int = 0
        self.closed: bool = False

    def __iter__(self) -> CountingIterator[T]:
        return self

    def __next__(self) -> T:
        if self.closed:
            raise StopIteration
        self.next_count += 1
        try:
            item = next(self._iterator)
        except StopIteration:
            self.exhausted = True
            raise
        except BaseException as exc:
            self.upstream_errors.append(exc)
            raise
        self.yielded_items.append(item)
        return item

    def close(self) -> None:
        """Close the wrapped iterator idempotently if it supports ``close``."""
        self.close_count += 1
        if self.closed:
            return
        self.closed = True
        close_fn = getattr(self._iterator, "close", None)
        if callable(close_fn):
            close_fn()

    def __enter__(self) -> CountingIterator[T]:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()


class _FakeSourceStream(Generic[T]):
    """Lazy stream returned by ``FakeSource.read``."""

    def __init__(self, source: FakeSource[T]) -> None:
        self._source = source
        self._index: int = 0
        self._opened: bool = False
        self._closed: bool = False

    def __iter__(self) -> _FakeSourceStream[T]:
        return self

    def __next__(self) -> T:
        if self._closed:
            raise StopIteration
        if not self._opened:
            self._opened = True
            self._source.open_count += 1
            if self._source.open_error is not None:
                raise self._source.open_error
        self._source.data_next_count += 1
        if self._index >= len(self._source._items):
            self._source.exhausted = True
            raise StopIteration
        entry = self._source._items[self._index]
        self._index += 1
        if isinstance(entry, RaiseOnNext):
            raise entry.error
        self._source.yielded_items.append(entry)
        return entry

    def close(self) -> None:
        self._source.close_count += 1
        if self._closed:
            return
        self._closed = True
        self._source.closed = True

    def __enter__(self) -> _FakeSourceStream[T]:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()


class FakeSource(Generic[T]):
    """Instrumented source spy matching the ``DataSource`` protocol shape.

    Separates ``header()`` schema checks from lazy ``read()`` data pulls and
    supports injecting ``open_error``, ``header_error``, or ``RaiseOnNext`` items.
    """

    def __init__(
        self,
        items: Sequence[T | RaiseOnNext] = (),
        *,
        schema: tuple[str, ...] | None = None,
        header_error: BaseException | None = None,
        open_error: BaseException | None = None,
    ) -> None:
        self._items: tuple[T | RaiseOnNext, ...] = tuple(items)
        self._schema: tuple[str, ...] | None = schema
        self._header_error = header_error
        self.open_error = open_error
        self.header_calls: int = 0
        self.read_calls: int = 0
        self.open_count: int = 0
        self.data_next_count: int = 0
        self.close_count: int = 0
        self.closed: bool = False
        self.exhausted: bool = False
        self.yielded_items: list[T] = []

    def header(self) -> tuple[str, ...] | None:
        """Return cached/configured schema tuple without pulling data rows."""
        self.header_calls += 1
        if self._header_error is not None:
            raise self._header_error
        return self._schema

    def read(self, context: Any = None) -> _FakeSourceStream[T]:
        """Return a lazy iterator that opens only upon the first ``next()``."""
        del context
        self.read_calls += 1
        return _FakeSourceStream(self)


class SpyReporter:
    """Reporter spy recording ``report_skip`` calls in exact arrival order."""

    def __init__(self) -> None:
        self.events: list[Any] = []

    def report_skip(self, event: Any) -> None:
        """Record a ``SkipEvent`` emitted by a producer or sink."""
        self.events.append(event)

    @property
    def call_count(self) -> int:
        return len(self.events)

    def as_tuples(self) -> list[tuple[Any, Any, Any, Any]]:
        """Return recorded events as ``(step_index, step_name, origin, reason)``."""
        return [
            (
                getattr(event, "step_index", None),
                getattr(event, "step_name", None),
                getattr(event, "origin", None),
                getattr(event, "reason", None),
            )
            for event in self.events
        ]


@dataclass(frozen=True)
class SpySinkResult:
    """Lightweight write snapshot used when no production ``RunSummary`` factory is supplied."""

    written: int
    schema: tuple[str, ...] | None


class SpySink:
    """Instrumented sink spy recording schema, consumed items, and failures."""

    def __init__(
        self,
        *,
        on_item: Callable[[Any, int], None] | None = None,
        max_items: int | None = None,
        summary_factory: Callable[[int, Any], Any] | None = None,
    ) -> None:
        self._on_item = on_item
        self._max_items = max_items
        self._summary_factory = summary_factory
        self.call_count: int = 0
        self.received_schemas: list[tuple[str, ...] | None] = []
        self.input_next_count: int = 0
        self.consumed_items: list[Any] = []
        self.closed: bool = False

    def write_stream(
        self,
        records: Iterator[Any],
        schema: tuple[str, ...] | None,
        context: Any = None,
    ) -> Any:
        """Consume ``records`` lazily, record observations, and close on exit."""
        self.call_count += 1
        self.received_schemas.append(schema)
        iterator = iter(records)
        written = 0
        try:
            while self._max_items is None or written < self._max_items:
                self.input_next_count += 1
                try:
                    record = next(iterator)
                except StopIteration:
                    break
                if self._on_item is not None:
                    self._on_item(record, written)
                self.consumed_items.append(record)
                written += 1
        finally:
            close_fn = getattr(iterator, "close", None)
            if callable(close_fn):
                close_fn()
            self.closed = True

        if self._summary_factory is not None:
            return self._summary_factory(written, context)
        return SpySinkResult(written=written, schema=schema)


def assert_json_data_equal(actual: object, expected: object, *, path: str = "$") -> None:
    """Compare two JSON-decoded structures with strict Python type equality.

    Ensures ``True != 1``, ``1 != 1.0``, and ``"600" != 600`` while ignoring
    formatting and whitespace differences.
    """
    if type(actual) is not type(expected):
        raise AssertionError(
            f"Type mismatch at {path}: got {type(actual).__name__} ({actual!r}), "
            f"expected {type(expected).__name__} ({expected!r})"
        )
    if isinstance(expected, list):
        assert isinstance(actual, list)
        if len(actual) != len(expected):
            raise AssertionError(
                f"List length mismatch at {path}: got {len(actual)}, expected {len(expected)}"
            )
        for index, (actual_item, expected_item) in enumerate(zip(actual, expected, strict=True)):
            assert_json_data_equal(actual_item, expected_item, path=f"{path}[{index}]")
        return
    if isinstance(expected, dict):
        assert isinstance(actual, dict)
        if list(actual.keys()) != list(expected.keys()):
            raise AssertionError(
                f"Key order/set mismatch at {path}: got {list(actual.keys())!r}, "
                f"expected {list(expected.keys())!r}"
            )
        for key in expected:
            assert_json_data_equal(actual[key], expected[key], path=f"{path}.{key}")
        return
    if actual != expected:
        raise AssertionError(f"Value mismatch at {path}: got {actual!r}, expected {expected!r}")


def assert_json_matches_expected(actual_path: Path, expected_path: Path) -> None:
    """Load and strictly compare an actual JSON output file against a golden file."""
    actual = json.loads(actual_path.read_text(encoding="utf-8"))
    expected = json.loads(expected_path.read_text(encoding="utf-8"))
    assert_json_data_equal(actual, expected)


def read_csv_rows(path: Path) -> list[list[str]]:
    """Read a UTF-8 CSV file via ``csv.reader`` regardless of newline style."""
    with path.open("r", encoding="utf-8", newline="") as handle:
        return list(csv.reader(handle))


def assert_csv_matches_expected(actual_path: Path, expected_path: Path) -> None:
    """Compare actual CSV rows (including header and row order) against golden CSV."""
    actual_rows = read_csv_rows(actual_path)
    expected_rows = read_csv_rows(expected_path)
    assert actual_rows == expected_rows


def copy_scenario_to(
    scenario_name: str,
    target_dir: Path,
    examples_root: Path | None = None,
) -> Path:
    """Copy an approved scenario directory into ``target_dir`` for isolated execution."""
    root = examples_root if examples_root is not None else Path(__file__).resolve().parent.parent / "examples"
    source_dir = root / scenario_name
    destination = target_dir / scenario_name
    shutil.copytree(source_dir, destination)
    return destination


def normalize_report_text(text: str, *, tmp_root: Path | None = None) -> str:
    """Normalize temporary directory paths in CLI stdout/stderr for comparisons."""
    normalized = text.replace("\r\n", "\n")
    if tmp_root is not None:
        resolved = str(tmp_root.resolve())
        for variant in {str(tmp_root), resolved, tmp_root.as_posix(), tmp_root.resolve().as_posix()}:
            normalized = normalized.replace(variant, "<TMP>")
    return normalized


@dataclass(frozen=True)
class CliRunResult:
    """Captured result of invoking ``python -m datapipe`` in a subprocess."""

    returncode: int
    stdout: str
    stderr: str
    command: tuple[str, ...]
    cwd: Path

    @property
    def stdout_lines(self) -> list[str]:
        return self.stdout.splitlines()

    @property
    def stderr_lines(self) -> list[str]:
        return self.stderr.splitlines()


def run_datapipe_cli(
    args: Sequence[str | Path],
    *,
    cwd: Path,
    env: Mapping[str, str] | None = None,
    timeout: float = 30.0,
) -> CliRunResult:
    """Execute ``sys.executable -m datapipe <args>`` in an isolated subprocess."""
    command = (sys.executable, "-m", "datapipe", *(str(arg) for arg in args))
    process_env = dict(os.environ)
    process_env.setdefault("PYTHONUTF8", "1")
    process_env.setdefault("PYTHONIOENCODING", "utf-8")
    if env is not None:
        process_env.update(env)

    completed = subprocess.run(
        command,
        cwd=cwd,
        env=process_env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=timeout,
        check=False,
    )
    return CliRunResult(
        returncode=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
        command=command,
        cwd=cwd,
    )
