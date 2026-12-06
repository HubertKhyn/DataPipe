"""Row-level structural and filtering transforms (filter, select, rename, limit)."""

from __future__ import annotations

from collections.abc import Iterator
import math

from datapipe.errors import DataError
from datapipe.model import Origin, Record, Scalar
from datapipe.plan.steps import FilterStep, LimitStep, RenameStep, SelectStep
from datapipe.runtime import RunContext, process_records
from datapipe.transforms.base import RowTransform

__all__ = [
    "make_filter_transform",
    "make_limit_transform",
    "make_rename_transform",
    "make_select_transform",
]


def _validate_step_index(step_index: int) -> int:
    if isinstance(step_index, bool) or not isinstance(step_index, int):
        raise TypeError(
            f"step_index must be an int (not bool), got {type(step_index).__name__}"
        )
    if step_index < 1:
        raise ValueError(f"step_index must be >= 1, got {step_index}")
    return step_index


def _is_number(value: Scalar) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float))


def _compare_values(
    left: Scalar,
    right: Scalar,
    op: str,
    origin: Origin | None,
) -> bool:
    if left is None or right is None:
        raise DataError(
            f"Operator {op!r} does not accept null values",
            reason="invalid_comparison",
            origin=origin,
        )

    if op in ("eq", "ne"):
        if isinstance(left, bool) or isinstance(right, bool):
            if isinstance(left, bool) and isinstance(right, bool):
                matched = left is right
                return matched if op == "eq" else not matched
            raise DataError(
                f"Operator {op!r} cannot compare bool with {type(right if isinstance(left, bool) else left).__name__}",
                reason="invalid_comparison",
                origin=origin,
            )

        if isinstance(left, str) and isinstance(right, str):
            matched = left == right
            return matched if op == "eq" else not matched

        if _is_number(left) and _is_number(right):
            if isinstance(left, float) and not math.isfinite(left):
                raise DataError(
                    f"Non-finite float {left!r} in comparison",
                    reason="non_finite_number",
                    origin=origin,
                )
            if isinstance(right, float) and not math.isfinite(right):
                raise DataError(
                    f"Non-finite float {right!r} in comparison",
                    reason="non_finite_number",
                    origin=origin,
                )
            matched = left == right
            return matched if op == "eq" else not matched

        raise DataError(
            f"Incompatible types for operator {op!r}: {type(left).__name__} vs {type(right).__name__}",
            reason="invalid_comparison",
            origin=origin,
        )

    # Ordering operators (<, <=, >, >=) reject bool or None in operands.
    if isinstance(left, bool) or isinstance(right, bool):
        raise DataError(
            f"Operator {op!r} does not accept boolean operands",
            reason="invalid_comparison",
            origin=origin,
        )

    if _is_number(left) and _is_number(right):
        if isinstance(left, float) and not math.isfinite(left):
            raise DataError(
                f"Non-finite float {left!r} in comparison",
                reason="non_finite_number",
                origin=origin,
            )
        if isinstance(right, float) and not math.isfinite(right):
            raise DataError(
                f"Non-finite float {right!r} in comparison",
                reason="non_finite_number",
                origin=origin,
            )
        if op == "lt":
            return bool(left < right)
        if op == "le":
            return bool(left <= right)
        if op == "gt":
            return bool(left > right)
        if op == "ge":
            return bool(left >= right)

    if isinstance(left, str) and isinstance(right, str):
        if op == "lt":
            return left < right
        if op == "le":
            return left <= right
        if op == "gt":
            return left > right
        if op == "ge":
            return left >= right

    raise DataError(
        f"Incompatible types for operator {op!r}: {type(left).__name__} vs {type(right).__name__}",
        reason="invalid_comparison",
        origin=origin,
    )


def make_filter_transform(step: FilterStep, step_index: int) -> RowTransform:
    """Build a lazy filter transform preserving matching Records."""
    _validate_step_index(step_index)

    def _apply(record: Record) -> Record | None:
        if step.column not in record.data:
            raise DataError(
                f"Column {step.column!r} missing in record",
                reason="missing_column",
                origin=record.origin,
            )
        val = record.data[step.column]
        if step.operator == "is_null":
            matched = val is None
        elif step.operator == "is_not_null":
            matched = val is not None
        else:
            matched = _compare_values(val, step.value, step.operator, record.origin)
        return record if matched else None

    def _transform(upstream: Iterator[Record], context: RunContext) -> Iterator[Record]:
        return process_records(upstream, context, _apply)

    return _transform


def make_select_transform(step: SelectStep, step_index: int) -> RowTransform:
    """Build a lazy select transform projecting records to ordered columns."""
    _validate_step_index(step_index)

    def _apply(record: Record) -> Record:
        projected: dict[str, Scalar] = {}
        for col in step.columns:
            if col not in record.data:
                raise DataError(
                    f"Column {col!r} missing in record",
                    reason="missing_column",
                    origin=record.origin,
                )
            projected[col] = record.data[col]
        return record.with_data(projected)

    def _transform(upstream: Iterator[Record], context: RunContext) -> Iterator[Record]:
        return process_records(upstream, context, _apply)

    return _transform


def make_rename_transform(step: RenameStep, step_index: int) -> RowTransform:
    """Build a lazy rename transform renaming a column while preserving position."""
    _validate_step_index(step_index)

    def _apply(record: Record) -> Record:
        if step.column not in record.data:
            raise DataError(
                f"Source column {step.column!r} missing in record",
                reason="missing_column",
                origin=record.origin,
            )
        if step.column != step.to and step.to in record.data:
            raise DataError(
                f"Target column {step.to!r} already exists in record",
                reason="column_collision",
                origin=record.origin,
            )
        renamed: dict[str, Scalar] = {}
        for key, val in record.data.items():
            if key == step.column:
                renamed[step.to] = val
            else:
                renamed[key] = val
        return record.with_data(renamed)

    def _transform(upstream: Iterator[Record], context: RunContext) -> Iterator[Record]:
        return process_records(upstream, context, _apply)

    return _transform


def make_limit_transform(step: LimitStep, step_index: int) -> RowTransform:
    """Build a lazy limit transform stopping after at most step.count emitted records."""
    _validate_step_index(step_index)

    def _transform(upstream: Iterator[Record], context: RunContext) -> Iterator[Record]:
        if step.count == 0:
            close = getattr(upstream, "close", None)
            if callable(close):
                close()
            return
            yield  # pragma: no cover

        emitted = 0
        try:
            for record in process_records(upstream, context, lambda r: r):
                yield record
                emitted += 1
                if emitted >= step.count:
                    break
        finally:
            close = getattr(upstream, "close", None)
            if callable(close):
                close()

    return _transform