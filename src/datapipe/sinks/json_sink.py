"""Streaming JSON sink writing one array of objects (D2)."""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.runtime import RunContext, RunSummary
from datapipe.sinks.atomic import atomic_write
from datapipe.sinks.base import (
    close_iterator,
    output_context,
    prepared_rows,
    same_columns,
    validate_schema,
)

__all__ = ["JsonSink", "encode_record"]


def encode_record(record: Record, columns: frozenset[str] | None) -> str:
    """Serialise one record as a JSON object, keeping native types and key order.

    With a known schema the record must contain exactly the schema's columns
    (in any order). The schema never reorders keys: the object keeps the order
    the record has.
    """
    data = record.data
    if columns is not None and not same_columns(data, columns):
        missing = sorted(columns - data.keys())
        unexpected = [key for key in data if key not in columns]
        raise DataError(
            "Record columns do not match the output schema: "
            f"missing {missing}, unexpected {unexpected}",
            reason="schema_mismatch",
            origin=record.origin,
        )
    try:
        return json.dumps(dict(data), ensure_ascii=False, allow_nan=False)
    except ValueError as error:  # e.g. an int with more than 4300 digits
        raise DataError(
            f"Record cannot be written as JSON: {error}",
            reason="unserializable_value",
            origin=record.origin,
        ) from error


class JsonSink:
    """Write records as a UTF-8 JSON array and atomically replace one target file."""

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
        """Stream ``records`` as ``[obj, obj, ...]``; an empty stream gives ``[]``.

        Elements are written one by one, never collected in memory. Each
        element is fully encoded before anything of it (including the comma
        before it) reaches the file, so a skipped record leaves no trace.
        """
        known_schema = validate_schema(schema)
        columns = frozenset(known_schema) if known_schema is not None else None
        ctx = output_context(context)
        rows = prepared_rows(records, ctx, lambda record: encode_record(record, columns))
        written = 0
        try:
            with atomic_write(self._target) as handle:
                handle.write("[")
                for element in rows:
                    handle.write("\n  " if written == 0 else ",\n  ")
                    handle.write(element)
                    written += 1
                handle.write("\n]" if written else "]")
        finally:
            rows.close()
            close_iterator(records)
        return ctx.finish_summary(self._target, written)
