"""Deduplication transform (remove_duplicates)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import TypeAlias
from datapipe.errors import DataError
from datapipe.model import Record, Scalar
from datapipe.plan.steps import RemoveDuplicatesStep
from datapipe.runtime import RunContext, process_records
from datapipe.transforms.base import RowTransform

__all__ = ["make_remove_duplicates_transform"]

_KeyItem: TypeAlias = tuple[str, object]


def _validate_step_index(step_index: int) -> int:
    if isinstance(step_index, bool) or not isinstance(step_index, int):
        raise TypeError(
            f"step_index must be an int (not bool), got {type(step_index).__name__}"
        )
    if step_index < 1:
        raise ValueError(f"step_index must be >= 1, got {step_index}")
    return step_index


def _scalar_key_part(val: Scalar) -> tuple[str, object]:
    # Include exact type so int(1) and bool(True) or float(1.0) are distinguished cleanly.
    return (type(val).__qualname__, val)


def make_remove_duplicates_transform(
    step: RemoveDuplicatesStep,
    step_index: int,
) -> RowTransform:
    """Build a lazy deduplication transform keeping the first occurrence of each key."""
    _validate_step_index(step_index)

    def _transform(upstream: Iterator[Record], context: RunContext) -> Iterator[Record]:
        seen: set[tuple[tuple[str, object], ...]] = set()

        def _apply(record: Record) -> Record | None:
            if step.by is None:
                cols = tuple(record.data.keys())
            else:
                for col in step.by:
                    if col not in record.data:
                        raise DataError(
                            f"Column {col!r} missing in record",
                            reason="missing_column",
                            origin=record.origin,
                        )
                cols = step.by

            key = tuple(_scalar_key_part(record.data[col]) for col in cols)
            if key in seen:
                return None
            seen.add(key)
            return record

        return process_records(upstream, context, _apply)

    return _transform