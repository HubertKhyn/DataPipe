"""Streaming CSV sink with a known or dynamically determined header (D2)."""

from __future__ import annotations

import csv
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

from datapipe.errors import DataError, OutputError
from datapipe.model import Record, Scalar
from datapipe.runtime import RunContext, RunSummary
from datapipe.sinks.atomic import atomic_write
from datapipe.sinks.base import (
    close_iterator,
    output_context,
    prepared_rows,
    same_columns,
    validate_schema,
)

__all__ = ["CsvSink", "format_cell"]


def format_cell(value: Scalar, *, record: Record, column: str) -> str:
    """Convert one flat scalar to its CSV text.

    ``None`` -> empty cell, ``bool`` -> ``true``/``false``, numbers and strings
    as text. The bool check must come before the number check because
    ``True`` is also an ``int`` in Python.
    """
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return value
    try:
        return str(value)
    except ValueError as error:  # e.g. an int with more than 4300 digits
        raise DataError(
            f"Value in column {column!r} cannot be written as text: {error}",
            reason="unserializable_value",
            origin=record.origin,
        ) from error


class _CsvRows:
    """Turns records into CSV rows and remembers the header once it is known."""

    __slots__ = ("columns", "header", "header_pending")

    def __init__(self, schema: tuple[str, ...] | None) -> None:
        self.header: tuple[str, ...] | None = schema
        self.columns: frozenset[str] | None = (
            frozenset(schema) if schema is not None else None
        )
        self.header_pending = False

    def prepare(self, record: Record) -> list[str]:
        data = record.data
        if self.header is None:
            if not data:
                raise DataError(
                    "Record has no columns; a CSV row needs at least one column",
                    reason="empty_record",
                    origin=record.origin,
                )
            # The first accepted record defines the header and the column order.
            self.header = tuple(data)
            self.columns = frozenset(self.header)
            self.header_pending = True
        elif self.columns is not None and not same_columns(data, self.columns):
            missing = [column for column in self.header if column not in data]
            unexpected = [key for key in data if key not in self.header]
            raise DataError(
                "Record columns do not match the CSV header: "
                f"missing {missing}, unexpected {unexpected}",
                reason="schema_mismatch",
                origin=record.origin,
            )
        # Same set of keys in any order is fine; the header decides the order.
        return [
            format_cell(data[column], record=record, column=column)
            for column in self.header
        ]


class CsvSink:
    """Write records as UTF-8 CSV and atomically replace one target file."""

    __slots__ = ("_target",)

    def __init__(self, target: Path) -> None:
        if not isinstance(target, Path):
            raise TypeError(f"target must be a Path, got {type(target).__name__}")
        self._target = target

    @property
    def target(self) -> Path:
        """Resolved output file this sink replaces."""
        return self._target

    def write_stream(
        self,
        records: Iterator[Record],
        schema: tuple[str, ...] | None,
        context: RunContext,
    ) -> RunSummary:
        """Stream ``records`` into the target CSV and return the run summary.

        * Known ``schema``: it is the header, written before the first record
          is read (so an empty stream gives a header-only file).
        * ``schema is None``: the first accepted record defines the header;
          every later record must have the same set of columns.
        * Empty stream with unknown schema: ``OutputError`` and no new file,
          because there is no honest header to write.
        """
        known_schema = validate_schema(schema)
        ctx = output_context(context)
        builder = _CsvRows(known_schema)
        rows = prepared_rows(records, ctx, builder.prepare)
        written = 0
        try:
            with atomic_write(self._target) as handle:
                writer = csv.writer(handle, lineterminator="\n")
                if known_schema is not None:
                    self._write_row(writer, known_schema)
                for row in rows:
                    if builder.header_pending:
                        assert builder.header is not None
                        self._write_row(writer, builder.header)
                        builder.header_pending = False
                    self._write_row(writer, row)
                    written += 1
                if builder.header is None:
                    raise OutputError(
                        f"Cannot write CSV output {self._target}: the output schema "
                        "is unknown and no record was produced, so there is no "
                        "header to write"
                    )
        finally:
            rows.close()
            close_iterator(records)
        return ctx.finish_summary(self._target, written)

    def _write_row(self, writer: Any, row: Sequence[str]) -> None:
        """Write one row; a ``csv.Error`` is a technical output failure."""
        try:
            writer.writerow(row)
        except csv.Error as error:
            raise OutputError(
                f"Cannot write CSV output {self._target}: {error}"
            ) from error
