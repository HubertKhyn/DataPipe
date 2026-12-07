"""Public sink protocol and the row-preparation loop shared by all file sinks."""

from __future__ import annotations

from collections.abc import Callable, Generator, Iterator, Mapping
from typing import Protocol, TypeVar

from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.runtime import RunContext, RunSummary

__all__ = [
    "OUTPUT_STEP_INDEX",
    "OUTPUT_STEP_NAME",
    "DataSink",
    "close_iterator",
    "output_context",
    "prepared_rows",
    "same_columns",
    "validate_schema",
]

OUTPUT_STEP_INDEX = 0
"""Reporting position of the output stage (sources use ``0:input``)."""

OUTPUT_STEP_NAME = "output"

T = TypeVar("T")


class DataSink(Protocol):
    """A file sink that pulls the whole record stream and commits one target file."""

    def write_stream(
        self,
        records: Iterator[Record],
        schema: tuple[str, ...] | None,
        context: RunContext,
    ) -> RunSummary:
        """Consume ``records``, atomically replace the target and return the summary.

        ``schema`` is the output schema derived by the runner before any data was
        read (``None`` when it cannot be known statically). The summary is
        created only after the target has been successfully replaced.
        """
        ...


def output_context(context: RunContext) -> RunContext:
    """Return the ``0:output`` reporting context sharing the run statistics."""
    if not isinstance(context, RunContext):
        raise TypeError(f"context must be a RunContext, got {type(context).__name__}")
    return context.child_for_step(OUTPUT_STEP_INDEX, OUTPUT_STEP_NAME)


def validate_schema(schema: object) -> tuple[str, ...] | None:
    """Check that the runner passed ``None`` or a tuple of unique column names."""
    if schema is None:
        return None
    if not isinstance(schema, tuple):
        raise TypeError(f"schema must be a tuple or None, got {type(schema).__name__}")
    for column in schema:
        if not isinstance(column, str) or not column.strip():
            raise ValueError(f"schema columns must be non-empty strings, got {column!r}")
    if len(set(schema)) != len(schema):
        raise ValueError(f"schema columns must be unique, got {schema!r}")
    return schema


def prepared_rows(
    records: Iterator[Record],
    context: RunContext,
    prepare: Callable[[Record], T],
) -> Generator[T, None, None]:
    """Lazily turn records into serialisable rows with localized strict/skip handling.

    Only ``prepare(record)`` is inside the ``try``: pulling the next record from
    upstream and handing the row to the writer stay outside of it, so a
    ``DataError`` coming from upstream or from the consumer is never mistaken
    for a bad output row. In ``skip`` mode a rejected row is reported exactly
    once and nothing of it is written.
    """
    for record in records:
        if not isinstance(record, Record):
            raise TypeError(
                f"sink received {type(record).__name__} instead of a Record"
            )
        try:
            row = prepare(record)
        except DataError as error:
            if context.mode != "skip":
                raise
            context.report_skip_once(error, record=record)
            continue
        yield row


def same_columns(data: Mapping[str, object], columns: frozenset[str]) -> bool:
    """True when ``data`` has exactly ``columns`` as keys, in any order."""
    return len(data) == len(columns) and all(key in columns for key in data)


def close_iterator(records: Iterator[Record]) -> None:
    """Close the upstream iterator if it supports it (generators do)."""
    close = getattr(records, "close", None)
    if callable(close):
        close()
