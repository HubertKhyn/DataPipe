"""Per-run execution context, skip reporting, summaries, and row skip adapter."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Literal, Protocol, TypeAlias

from datapipe.errors import DataError
from datapipe.model import Origin, Record

Mode: TypeAlias = Literal["strict", "skip"]

_VALID_MODES: frozenset[str] = frozenset({"strict", "skip"})

__all__ = [
    "Mode",
    "Reporter",
    "RunContext",
    "RunSummary",
    "SkipEvent",
    "StepSummary",
    "process_records",
]


def _validate_non_negative_int(value: object, field_name: str) -> int:
    """Validate that value is a non-negative non-bool integer."""
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(
            f"{field_name} must be an int (not bool), got {type(value).__name__}"
        )
    if value < 0:
        raise ValueError(f"{field_name} must be >= 0, got {value}")
    return value


@dataclass(frozen=True, slots=True)
class SkipEvent:
    """Single localized row skip event emitted by a producer."""

    step_index: int
    step_name: str
    origin: Origin | None
    reason: str


@dataclass(frozen=True, slots=True)
class StepSummary:
    """Aggregated skip count for one (step_index, step_name) position."""

    step_index: int
    step_name: str
    skipped: int


@dataclass(frozen=True, slots=True)
class RunSummary:
    """Immutable snapshot of a completed pipeline run."""

    output: Path
    written: int
    skipped: int
    by_step: tuple[StepSummary, ...]
    by_reason: Mapping[str, int]


class Reporter(Protocol):
    """Sink for immediate per-skip reporting events."""

    def report_skip(self, event: SkipEvent) -> None:
        """Handle a single SkipEvent emitted in skip mode."""
        ...


class _RunStats:
    """Mutable per-run skip counters shared across a RunContext family."""

    __slots__ = ("skipped", "by_step", "by_reason")

    def __init__(self) -> None:
        self.skipped: int = 0
        self.by_step: dict[tuple[int, str], int] = {}
        self.by_reason: dict[str, int] = {}


class RunContext:
    """Per-run execution context holding mode, step identity, reporter, and shared stats."""

    __slots__ = ("_mode", "_reporter", "_stats", "_step_index", "_step_name")

    def __init__(
        self,
        *,
        mode: Mode,
        reporter: Reporter | None,
        stats: _RunStats,
        step_index: int | None,
        step_name: str | None,
    ) -> None:
        self._mode: Mode = mode
        self._reporter: Reporter | None = reporter
        self._stats: _RunStats = stats
        self._step_index: int | None = step_index
        self._step_name: str | None = step_name

    @classmethod
    def create(
        cls,
        mode: Mode,
        reporter: Reporter | None = None,
    ) -> RunContext:
        """Create a fresh root RunContext with empty per-run statistics."""
        if not isinstance(mode, str) or mode not in _VALID_MODES:
            raise ValueError(f"mode must be 'strict' or 'skip', got {mode!r}")
        if reporter is not None and not callable(
            getattr(reporter, "report_skip", None)
        ):
            raise TypeError(
                "reporter must provide a callable report_skip(event) method or be None"
            )
        return cls(
            mode=mode,  # type: ignore[arg-type]
            reporter=reporter,
            stats=_RunStats(),
            step_index=None,
            step_name=None,
        )

    @property
    def mode(self) -> Mode:
        """Execution error mode ('strict' or 'skip')."""
        return self._mode

    @property
    def step_index(self) -> int | None:
        """Current reporting step index (0 for input/output, 1-based for YAML steps)."""
        return self._step_index

    @property
    def step_name(self) -> str | None:
        """Current reporting step name, or None on the root context."""
        return self._step_name

    def child_for_step(self, step_index: int, step_name: str) -> RunContext:
        """Return a child context bound to one step position, sharing per-run stats."""
        validated_index = _validate_non_negative_int(step_index, "step_index")
        if not isinstance(step_name, str):
            raise TypeError(
                f"step_name must be a str, got {type(step_name).__name__}"
            )
        if not step_name.strip():
            raise ValueError("step_name must be a non-empty string")
        return RunContext(
            mode=self._mode,
            reporter=self._reporter,
            stats=self._stats,
            step_index=validated_index,
            step_name=step_name,
        )

    def report_skip_once(
        self,
        error: DataError,
        *,
        record: Record | None = None,
    ) -> None:
        """Record and emit one skip event for a locally caught DataError."""
        if not isinstance(error, DataError):
            raise TypeError(
                f"error must be a DataError, got {type(error).__name__}"
            )
        if record is not None and not isinstance(record, Record):
            raise TypeError(
                f"record must be a Record or None, got {type(record).__name__}"
            )
        if self._mode != "skip":
            raise RuntimeError(
                "report_skip_once cannot be called when mode is 'strict'"
            )
        if self._step_index is None or self._step_name is None:
            raise RuntimeError(
                "report_skip_once requires a step context created with child_for_step()"
            )

        origin = (
            error.origin
            if error.origin is not None
            else (record.origin if record is not None else None)
        )
        event = SkipEvent(
            step_index=self._step_index,
            step_name=self._step_name,
            origin=origin,
            reason=error.reason,
        )

        self._stats.skipped += 1
        step_key = (self._step_index, self._step_name)
        self._stats.by_step[step_key] = self._stats.by_step.get(step_key, 0) + 1
        self._stats.by_reason[error.reason] = (
            self._stats.by_reason.get(error.reason, 0) + 1
        )

        if self._reporter is not None:
            self._reporter.report_skip(event)

    def finish_summary(self, output: Path, written: int) -> RunSummary:
        """Return an immutable RunSummary snapshot after a committed output write."""
        if not isinstance(output, Path):
            raise TypeError(
                f"output must be a Path, got {type(output).__name__}"
            )
        validated_written = _validate_non_negative_int(written, "written")
        by_step = tuple(
            StepSummary(step_index=idx, step_name=name, skipped=count)
            for (idx, name), count in sorted(self._stats.by_step.items())
        )
        by_reason = MappingProxyType(dict(sorted(self._stats.by_reason.items())))
        return RunSummary(
            output=output,
            written=validated_written,
            skipped=self._stats.skipped,
            by_step=by_step,
            by_reason=by_reason,
        )


def process_records(
    upstream: Iterator[Record],
    context: RunContext,
    operation: Callable[[Record], Record | None],
) -> Iterator[Record]:
    """Lazily apply a synchronous row operation with localized strict/skip handling."""
    if not isinstance(context, RunContext):
        raise TypeError(
            f"context must be a RunContext, got {type(context).__name__}"
        )
    if not callable(operation):
        raise TypeError("operation must be callable")
    return _process_records_stream(upstream, context, operation)


def _process_records_stream(
    upstream: Iterator[Record],
    context: RunContext,
    operation: Callable[[Record], Record | None],
) -> Iterator[Record]:
    """Generator body keeping upstream iteration and yield outside the skip try."""
    try:
        for record in upstream:
            try:
                result = operation(record)
            except DataError as error:
                if context.mode != "skip":
                    raise
                context.report_skip_once(error, record=record)
                continue
            else:
                if result is None:
                    continue
                if not isinstance(result, Record):
                    raise TypeError(
                        "Row operation must return Record or None, "
                        f"got {type(result).__name__}"
                    )
                yield result
    finally:
        close = getattr(upstream, "close", None)
        if callable(close):
            close()
