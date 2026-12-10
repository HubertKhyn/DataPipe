"""Sorting transform (sort) over stream of Records."""

from __future__ import annotations

from collections.abc import Iterator
import math
from typing import TypeAlias

from datapipe.errors import DataError
from datapipe.model import Origin, Record, Scalar
from datapipe.plan.steps import SortStep
from datapipe.runtime import RunContext, process_records
from datapipe.transforms.base import RowTransform

__all__ = ["make_sort_transform"]

_SortScalar: TypeAlias = int | float | str


def _validate_step_index(step_index: int) -> int:
    if isinstance(step_index, bool) or not isinstance(step_index, int):
        raise TypeError(
            f"step_index must be an int (not bool), got {type(step_index).__name__}"
        )
    if step_index < 1:
        raise ValueError(f"step_index must be >= 1, got {step_index}")
    return step_index


def _sort_key_part(
    val: Scalar,
    col: str,
    origin: Origin | None,
) -> tuple[str, _SortScalar]:
    """Validate one sort key value (rejecting None, bool, and non-finite floats)."""
    if val is None:
        raise DataError(
            f"Cannot sort column {col!r} containing null value",
            reason="invalid_sort_value",
            origin=origin,
        )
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
        return ("number", val)
    if isinstance(val, str):
        return ("str", val)

    raise DataError(
        f"Unsupported value type {type(val).__name__} in sort column {col!r}",
        reason="invalid_sort_value",
        origin=origin,
    )


def make_sort_transform(step: SortStep, step_index: int) -> RowTransform:
    """Build a blocking stable sort transform validating keys before buffering."""
    _validate_step_index(step_index)

    def _transform(upstream: Iterator[Record], context: RunContext) -> Iterator[Record]:
        expected_categories: list[str | None] = [None] * len(step.by)
        keyed: list[tuple[tuple[_SortScalar, ...], int, Record]] = []

        def _collect(record: Record) -> Record:
            categories: list[str] = []
            values: list[_SortScalar] = []
            for idx, col in enumerate(step.by):
                if col not in record.data:
                    raise DataError(
                        f"Column {col!r} missing in record during sort",
                        reason="missing_column",
                        origin=record.origin,
                    )
                category, key_val = _sort_key_part(
                    record.data[col], col, record.origin
                )
                expected = expected_categories[idx]
                if expected is not None and expected != category:
                    raise DataError(
                        f"Incompatible types in sort column {col!r}: "
                        f"expected {expected}, got {category}",
                        reason="invalid_sort_value",
                        origin=record.origin,
                    )
                categories.append(category)
                values.append(key_val)

            # Commit type categories and buffer entry only after all keys pass.
            for idx, category in enumerate(categories):
                if expected_categories[idx] is None:
                    expected_categories[idx] = category
            keyed.append((tuple(values), len(keyed), record))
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
