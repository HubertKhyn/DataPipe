"""Command-line interface and stderr skip reporter for DataPipe."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
import sys
from typing import TextIO

from datapipe.config import load_config
from datapipe.errors import DataPipeError
from datapipe.execution import Runner
from datapipe.model import Origin
from datapipe.runtime import RunSummary, SkipEvent

__all__ = [
    "StderrReporter",
    "build_parser",
    "format_origin",
    "format_skip_event",
    "format_skipped_summary",
    "format_success_summary",
    "main",
]


def format_origin(origin: Origin | None) -> str:
    """Format an Origin as '<source>:<position>' for CLI diagnostics."""
    if origin is None:
        return "unknown:unknown"
    source = origin.source if origin.source is not None else "unknown"
    if origin.position is None:
        position = "unknown"
    elif isinstance(origin.position, tuple):
        position = f"{origin.position[0]}-{origin.position[1]}"
    else:
        position = str(origin.position)
    return f"{source}:{position}"


def format_skip_event(event: SkipEvent) -> str:
    """Format a single immediate skip warning line."""
    return (
        f"SKIP step={event.step_index}:{event.step_name} "
        f"at={format_origin(event.origin)} reason={event.reason}"
    )


def format_skipped_summary(summary: RunSummary) -> str:
    """Format the final stderr skip summary line when skipped > 0."""
    by_step = ",".join(
        f"{item.step_index}:{item.step_name}:{item.skipped}"
        for item in summary.by_step
    )
    return f"SKIPPED total={summary.skipped} by_step={by_step}"


def format_success_summary(summary: RunSummary) -> str:
    """Format the single stdout summary line on successful completion."""
    return (
        f"OK output={summary.output} "
        f"written={summary.written} skipped={summary.skipped}"
    )


class StderrReporter:
    """Reporter writing each SkipEvent immediately to a text stream (default stderr)."""

    __slots__ = ("_stream",)

    def __init__(self, stream: TextIO | None = None) -> None:
        self._stream: TextIO | None = stream

    def report_skip(self, event: SkipEvent) -> None:
        target = self._stream if self._stream is not None else sys.stderr
        target.write(f"{format_skip_event(event)}\n")


def build_parser() -> argparse.ArgumentParser:
    """Create the standard argparse CLI parser for DataPipe."""
    parser = argparse.ArgumentParser(
        prog="datapipe",
        description="Execute a declarative DataPipe YAML pipeline.",
    )
    parser.add_argument(
        "config",
        type=Path,
        help="Path to the YAML pipeline configuration file.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the DataPipe CLI and return an exit code (0=ok, 1=error, 2=usage)."""
    parser = build_parser()
    try:
        args = parser.parse_args(list(argv) if argv is not None else None)
    except SystemExit as exc:
        if isinstance(exc.code, int):
            return exc.code
        return 1

    reporter = StderrReporter()
    try:
        config = load_config(args.config)
        summary = Runner.execute(config, reporter=reporter)
    except DataPipeError as error:
        sys.stderr.write(f"ERROR {type(error).__name__}: {error}\n")
        return 1

    sys.stdout.write(f"{format_success_summary(summary)}\n")
    if summary.skipped > 0:
        sys.stderr.write(f"{format_skipped_summary(summary)}\n")
    return 0
