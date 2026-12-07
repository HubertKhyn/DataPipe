"""Grouping and aggregation transform (group + aggregate)."""

from __future__ import annotations

from collections.abc import Iterator
import math

from datapipe.errors import DataError
from datapipe.model import Origin, Record, Scalar
from datapipe.plan.steps import AggregateStep, AggregationSpec, GroupStep
from datapipe.runtime import RunContext, process_records
from datapipe.transforms.base import RowTransform
from typing import TypeAlias

__all__ = ["make_group_aggregate_transform"]

_GroupKey: TypeAlias = tuple[tuple[str, object], ...]


def _validate_step_index(step_index: int) -> int:
    if isinstance(step_index, bool) or not isinstance(step_index, int):
        raise TypeError(
            f"step_index must be an int (not bool), got {type(step_index).__name__}"
        )
    if step_index < 1:
        raise ValueError(f"step_index must be >= 1, got {step_index}")
    return step_index


def _group_key_part(val: Scalar) -> tuple[str, object]:
    return (type(val).__qualname__, val)


def _require_numeric(val: Scalar, col: str, origin: Origin | None) -> int | float:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise DataError(
            f"Aggregate operation on column {col!r} requires numeric value, got {type(val).__name__}",
            reason="invalid_number",
            origin=origin,
        )
    if isinstance(val, float) and not math.isfinite(val):
        raise DataError(
            f"Non-finite float {val!r} in aggregate column {col!r}",
            reason="non_finite_number",
            origin=origin,
        )
    return val


def _compute_aggregation(
    spec: AggregationSpec,
    group_rows: list[Record],
    fallback_origin: Origin | None,
) -> Scalar:
    if spec.operation == "count":
        if spec.column is None:
            return len(group_rows)
        col = spec.column
        count_non_null = 0
        for rec in group_rows:
            if col not in rec.data:
                raise DataError(
                    f"Column {col!r} missing in record during aggregate",
                    reason="missing_column",
                    origin=rec.origin,
                )
            if rec.data[col] is not None:
                count_non_null += 1
        return count_non_null

    assert spec.column is not None
    col = spec.column

    if spec.operation == "sum":
        total: int | float = 0
        for rec in group_rows:
            if col not in rec.data:
                raise DataError(
                    f"Column {col!r} missing in record during aggregate",
                    reason="missing_column",
                    origin=rec.origin,
                )
            val = rec.data[col]
            if val is None:
                continue
            num = _require_numeric(val, col, rec.origin)
            try:
                total = total + num
            except OverflowError as exc:
                raise DataError(
                    f"Overflow in sum for column {col!r}",
                    reason="non_finite_result",
                    origin=rec.origin,
                ) from exc
            if isinstance(total, float) and not math.isfinite(total):
                raise DataError(
                    f"Non-finite sum result for column {col!r}",
                    reason="non_finite_result",
                    origin=rec.origin,
                )
        return total

    if spec.operation == "average":
        total_avg = 0.0
        n = 0
        for rec in group_rows:
            if col not in rec.data:
                raise DataError(
                    f"Column {col!r} missing in record during aggregate",
                    reason="missing_column",
                    origin=rec.origin,
                )
            val = rec.data[col]
            if val is None:
                continue
            num = _require_numeric(val, col, rec.origin)
            total_avg += float(num)
            n += 1
        if n == 0:
            return None
        avg = total_avg / n
        if not math.isfinite(avg):
            raise DataError(
                f"Non-finite average result for column {col!r}",
                reason="non_finite_result",
                origin=fallback_origin,
            )
        return avg

    if spec.operation in ("min", "max"):
        best: Scalar = None
        for rec in group_rows:
            if col not in rec.data:
                raise DataError(
                    f"Column {col!r} missing in record during aggregate",
                    reason="missing_column",
                    origin=rec.origin,
                )
            val = rec.data[col]
            if val is None:
                continue
            if isinstance(val, bool):
                raise DataError(
                    f"Boolean value not supported in {spec.operation} on column {col!r}",
                    reason="invalid_comparison",
                    origin=rec.origin,
                )
            if isinstance(val, float) and not math.isfinite(val):
                raise DataError(
                    f"Non-finite float {val!r} in {spec.operation} on column {col!r}",
                    reason="non_finite_number",
                    origin=rec.origin,
                )
            if best is None:
                best = val
                continue
            if type(best) is not type(val) and not (
                isinstance(best, (int, float))
                and isinstance(val, (int, float))
                and not isinstance(best, bool)
                and not isinstance(val, bool)
            ):
                raise DataError(
                    f"Incompatible types in {spec.operation} for column {col!r}",
                    reason="invalid_comparison",
                    origin=rec.origin,
                )
            if spec.operation == "min" and val < best:  # type: ignore[operator]
                best = val
            elif spec.operation == "max" and val > best:  # type: ignore[operator]
                best = val
        return best

    raise AssertionError(f"Unsupported aggregate operation: {spec.operation!r}")


def make_group_aggregate_transform(
    group_step: GroupStep,
    aggregate_step: AggregateStep,
    step_index: int,
) -> RowTransform:
    """Build a transform grouping records by group_step.by and emitting aggregated Records."""
    _validate_step_index(step_index)

    def _transform(upstream: Iterator[Record], context: RunContext) -> Iterator[Record]:
        groups: dict[_GroupKey, tuple[dict[str, Scalar], list[Record], Origin | None]] = {}

        def _collect(record: Record) -> Record:
            key_parts: list[tuple[str, object]] = []
            group_vals: dict[str, Scalar] = {}
            for col in group_step.by:
                if col not in record.data:
                    raise DataError(
                        f"Group column {col!r} missing in record",
                        reason="missing_column",
                        origin=record.origin,
                    )
                val = record.data[col]
                group_vals[col] = val
                key_parts.append(_group_key_part(val))

            gkey = tuple(key_parts)
            if gkey not in groups:
                groups[gkey] = (group_vals, [record], record.origin)
            else:
                groups[gkey][1].append(record)
            return record

        list(process_records(upstream, context, _collect))

        for group_position, (group_vals, rows, first_origin) in enumerate(
            groups.values(), start=1
        ):
            row_out: dict[str, Scalar] = dict(group_vals)
            for spec in aggregate_step.aggregations:
                row_out[spec.alias] = _compute_aggregation(spec, rows, first_origin)
            yield Record.synthetic(
                row_out, step_index=step_index, group_position=group_position
            )

    return _transform