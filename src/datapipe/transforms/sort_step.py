"""Sorting transform (sort) over stream of Records."""

from __future__ import annotations

from collections.abc import Iterator
import math

from datapipe.errors import DataError
from datapipe.model import Origin, Record, Scalar
from datapipe.plan.steps import SortStep
from datapipe.runtime import RunContext, process_records
from datapipe.transforms.base import RowTransform

__all__ = ["make_sort_transform"]


def _validate_step_index(step_index: int) -> int:
    if isinstance(step_index, bool) or not isinstance(step_index, int):
        raise TypeError(
            f"step_index must be an int (not bool), got {type(step_index).__name__}"
        )
    if step_index < 1:
        raise ValueError(f"step_index must be >= 1, got {step_index}")
    return step_index


def _sort_key_part(val: Scalar, col: str, origin: Origin | None) -> tuple[int, object]:
    """Build a comparable sort key part that rejects bool and non-finite floats."""
    if val is None:
        # Nulls first in ascending order; reversed cleanly when direction == "desc".
        return (0, 0)
    if isinstance(val, bool):
        raise DataError(
            f"Cannot sort column {col!r} containing boolean value {val!r}",
            reason="invalid_sort_value",
            origin=origin,
        )
    if isinstance(val, (int, float)):
        if isinstance(val, float) and not math.isfinite(val):
            raise DataError(
                f"Cannot sort column {col!r} containing non-finite float {val!r}",
                reason="non_finite_number",
                origin=origin,
            )
        return (1, val)
    if isinstance(val, str):
        return (2, val)

    raise DataError(
        f"Unsupported value type {type(val).__name__} in sort column {col!r}",
        reason="invalid_sort_value",
        origin=origin,
    )


def make_sort_transform(step: SortStep, step_index: int) -> RowTransform:
    """Build a transform sorting records by step.by in step.direction order."""
    _validate_step_index(step_index)

    def _transform(upstream: Iterator[Record], context: RunContext) -> Iterator[Record]:
        validated_records: list[Record] = []
        keyed: list[tuple[tuple[tuple[int, object], ...], int, Record]] = []

        def _collect(record: Record) -> Record:
            parts: list[tuple[int, object]] = []
            for col in step.by:
                if col not in record.data:
                    raise DataError(
                        f"Column {col!r} missing in record during sort",
                        reason="missing_column",
                        origin=record.origin,
                    )
                parts.append(_sort_key_part(record.data[col], col, record.origin))
            idx = len(validated_records)
            validated_records.append(record)
            keyed.append((tuple(parts), idx, record))
            return record

        list(process_records(upstream, context, _collect))

        reverse = step.direction == "desc"
        # Preserve relative order for equal keys using deterministic tie-breaker.
        if not reverse:
            keyed.sort(key=lambda item: (item[0], item[1]))
        else:
            keyed.sort(key=lambda item: (item[0], -item[1]), reverse=True)

        for _, _, rec in keyed:
            yield rec

    return _transform