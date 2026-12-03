"""Streaming UTF-8 CSV source with header caching and localized row skip handling."""

from __future__ import annotations

import csv
from collections.abc import Iterator
from pathlib import Path
from typing import TextIO

from datapipe.errors import DataError, InputError
from datapipe.model import Origin, Record, Scalar
from datapipe.runtime import RunContext

__all__ = ["CsvSource"]


def _validate_header(raw_header: list[str], path: Path) -> tuple[str, ...]:
    """Validate that CSV header has at least one non-empty unique column name."""
    if not raw_header:
        raise InputError(f"CSV header cannot be empty in {path}")
    seen: set[str] = set()
    for index, name in enumerate(raw_header, start=1):
        if not name.strip():
            raise InputError(
                f"CSV header column {index} is empty or blank in {path}"
            )
        if name in seen:
            raise InputError(
                f"Duplicate CSV header column {name!r} in {path}"
            )
        seen.add(name)
    return tuple(raw_header)


def _input_context(context: RunContext) -> RunContext:
    """Bind ``context`` to step ``0:input`` for source-level skip reporting."""
    if context.step_index == 0 and context.step_name == "input":
        return context
    return context.child_for_step(0, "input")


def _build_record(
    header: tuple[str, ...],
    row: list[str],
    origin: Origin,
) -> Record:
    """Convert a parsed CSV row into an immutable Record or raise localized DataError."""
    if len(row) != len(header):
        raise DataError(
            f"CSV row at {origin.source}:{origin.position} has {len(row)} columns, "
            f"expected {len(header)}",
            reason="bad_length",
            origin=origin,
        )
    data: dict[str, Scalar] = {
        column: (None if value == "" else value)
        for column, value in zip(header, row, strict=True)
    }
    return Record(data, origin=origin)


class CsvSource:
    """Lazy UTF-8 CSV data source with cached header validation.

    All non-empty cells stay ``str`` (no implicit type inference), and empty
    cells ``""`` become ``None``. Invalid header definitions, I/O errors, UTF-8
    decoding failures, and unrecoverable ``csv.Error`` raise fatal ``InputError``.
    Only successfully parsed logical records with an invalid column count raise
    skippable ``DataError``.
    """

    def __init__(self, path: Path | str) -> None:
        if not isinstance(path, (Path, str)):
            raise TypeError(
                f"CsvSource path must be Path or str, got {type(path).__name__}"
            )
        self._path: Path = Path(path)
        self._header_cache: tuple[str, ...] | None = None

    @property
    def path(self) -> Path:
        """Path to the CSV file backing this source."""
        return self._path

    def _open_utf8(self) -> TextIO:
        """Open the CSV file in UTF-8 mode, wrapping OSError into InputError."""
        try:
            return self._path.open("r", encoding="utf-8", newline="")
        except OSError as exc:
            raise InputError(
                f"Cannot open CSV file {self._path}: {exc}"
            ) from exc

    def _read_validated_header(
        self, reader: Iterator[list[str]]
    ) -> tuple[str, ...]:
        """Read and validate the first logical CSV record as the header."""
        try:
            raw_header = next(reader)
        except StopIteration as exc:
            raise InputError(
                f"CSV file has no header: {self._path}"
            ) from exc
        except (OSError, UnicodeDecodeError, csv.Error) as exc:
            raise InputError(
                f"Cannot read CSV header from {self._path}: {exc}"
            ) from exc
        return _validate_header(raw_header, self._path)

    def header(self) -> tuple[str, ...]:
        """Return cached CSV column names, reading only the header row if needed."""
        if self._header_cache is not None:
            return self._header_cache
        with self._open_utf8() as handle:
            reader = csv.reader(handle, strict=True)
            validated = self._read_validated_header(reader)
        self._header_cache = validated
        return validated

    def read(self, context: RunContext) -> Iterator[Record]:
        """Return a lazy iterator of CSV Records bound to ``context``."""
        if not isinstance(context, RunContext):
            raise TypeError(
                f"context must be a RunContext, got {type(context).__name__}"
            )
        input_ctx = _input_context(context)
        return self._stream_records(input_ctx)

    def _stream_records(self, input_ctx: RunContext) -> Iterator[Record]:
        """Lazily open, read header, and stream validated CSV data records."""
        source_name = str(self._path)
        with self._open_utf8() as handle:
            reader = csv.reader(handle, strict=True)
            header = self._read_validated_header(reader)
            if self._header_cache is None:
                self._header_cache = header

            while True:
                start_line = reader.line_num + 1
                try:
                    row = next(reader)
                except StopIteration:
                    break
                except (OSError, UnicodeDecodeError, csv.Error) as exc:
                    raise InputError(
                        f"Cannot read CSV record from {self._path} "
                        f"at line {start_line}: {exc}"
                    ) from exc

                end_line = reader.line_num
                position: int | tuple[int, int] = (
                    start_line if end_line <= start_line else (start_line, end_line)
                )
                origin = Origin(source=source_name, position=position)

                try:
                    record = _build_record(header, row, origin)
                except DataError as error:
                    if input_ctx.mode != "skip":
                        raise
                    input_ctx.report_skip_once(error)
                    continue
                else:
                    yield record
