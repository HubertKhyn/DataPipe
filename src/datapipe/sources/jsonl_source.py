"""Streaming UTF-8 JSON Lines source with localized row skip handling."""

from __future__ import annotations

import json
import math
from collections.abc import Iterator
from pathlib import Path
from typing import Any, TextIO

from datapipe.errors import DataError, InputError
from datapipe.model import Origin, Record, Scalar
from datapipe.runtime import RunContext

__all__ = ["JsonlSource"]


def _input_context(context: RunContext) -> RunContext:
    """Bind ``context`` to step ``0:input`` for source-level skip reporting."""
    if context.step_index == 0 and context.step_name == "input":
        return context
    return context.child_for_step(0, "input")


def _parse_jsonl_line(raw_line: str, origin: Origin) -> Record:
    """Parse and validate a single physical JSONL line into an immutable Record."""
    if not raw_line.strip():
        raise DataError(
            f"Empty JSONL line at {origin.source}:{origin.position}",
            reason="empty_line",
            origin=origin,
        )

    def _reject_constant(token: str) -> Any:
        raise DataError(
            f"Non-finite JSON constant {token!r} at {origin.source}:{origin.position}",
            reason="invalid_json_constant",
            origin=origin,
        )

    def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        obj: dict[str, Any] = {}
        for key, value in pairs:
            if key in obj:
                raise DataError(
                    f"Duplicate JSON key {key!r} at {origin.source}:{origin.position}",
                    reason="duplicate_key",
                    origin=origin,
                )
            obj[key] = value
        return obj

    try:
        parsed = json.loads(
            raw_line,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_constant,
        )
    except DataError:
        raise
    except json.JSONDecodeError as exc:
        raise DataError(
            f"Invalid JSON at {origin.source}:{origin.position}: {exc.msg}",
            reason="invalid_json",
            origin=origin,
        ) from exc

    if not isinstance(parsed, dict):
        raise DataError(
            f"JSONL line at {origin.source}:{origin.position} must be a JSON object, "
            f"got {type(parsed).__name__}",
            reason="non_object_root",
            origin=origin,
        )

    validated: dict[str, Scalar] = {}
    for key, value in parsed.items():
        if not isinstance(key, str) or not key.strip():
            raise DataError(
                f"JSONL column name must be a non-empty string at "
                f"{origin.source}:{origin.position}, got {key!r}",
                reason="invalid_key",
                origin=origin,
            )
        if isinstance(value, (dict, list)):
            raise DataError(
                f"Nested value for column {key!r} is not allowed at "
                f"{origin.source}:{origin.position}",
                reason="nested_value",
                origin=origin,
            )
        if isinstance(value, float) and not math.isfinite(value):
            raise DataError(
                f"Non-finite float for column {key!r} at "
                f"{origin.source}:{origin.position}",
                reason="non_finite_float",
                origin=origin,
            )
        if value is not None and not isinstance(value, (str, int, float, bool)):
            raise DataError(
                f"Unsupported scalar type {type(value).__name__} for column {key!r} "
                f"at {origin.source}:{origin.position}",
                reason="invalid_scalar",
                origin=origin,
            )
        validated[key] = value

    return Record(validated, origin=origin)


class JsonlSource:
    """Lazy UTF-8 JSON Lines data source with dynamic per-line schemas.

    ``header()`` always returns ``None`` without opening the file. Empty files
    yield zero records. Blank lines inside a file, invalid JSON, non-object
    roots, duplicate keys, nested values, and non-finite constants raise
    localized ``DataError`` (skippable in ``skip`` mode). Missing files, I/O
    errors, and UTF-8 decoding failures raise fatal ``InputError``.
    """

    def __init__(self, path: Path | str) -> None:
        if not isinstance(path, (Path, str)):
            raise TypeError(
                f"JsonlSource path must be Path or str, got {type(path).__name__}"
            )
        self._path: Path = Path(path)

    @property
    def path(self) -> Path:
        """Path to the JSON Lines file backing this source."""
        return self._path

    def header(self) -> tuple[str, ...] | None:
        """JSONL has dynamic schemas, so always return None without opening the file."""
        return None

    def _open_utf8(self) -> TextIO:
        """Open the JSONL file in UTF-8 mode, wrapping OSError into InputError."""
        try:
            return self._path.open("r", encoding="utf-8")
        except OSError as exc:
            raise InputError(
                f"Cannot open JSONL file {self._path}: {exc}"
            ) from exc

    def read(self, context: RunContext) -> Iterator[Record]:
        """Return a lazy iterator of JSONL Records bound to ``context``."""
        if not isinstance(context, RunContext):
            raise TypeError(
                f"context must be a RunContext, got {type(context).__name__}"
            )
        input_ctx = _input_context(context)
        return self._stream_records(input_ctx)

    def _stream_records(self, input_ctx: RunContext) -> Iterator[Record]:
        """Lazily open and stream validated JSON Lines records."""
        source_name = str(self._path)
        with self._open_utf8() as handle:
            line_number = 0
            while True:
                line_number += 1
                try:
                    raw_line = handle.readline()
                except (OSError, UnicodeDecodeError) as exc:
                    raise InputError(
                        f"Cannot read JSONL file {self._path} "
                        f"at line {line_number}: {exc}"
                    ) from exc

                if raw_line == "":
                    break

                origin = Origin(source=source_name, position=line_number)
                try:
                    record = _parse_jsonl_line(raw_line, origin)
                except DataError as error:
                    if input_ctx.mode != "skip":
                        raise
                    input_ctx.report_skip_once(error)
                    continue
                else:
                    yield record
