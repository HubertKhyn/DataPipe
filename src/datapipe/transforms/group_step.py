"""Memory-efficient fused grouping and aggregation transform (group + aggregate)."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import TypeAlias

from datapipe.errors import DataError, PlanError
from datapipe.model import Record, Scalar
from datapipe.plan.scheme import check_group_aggregate_output
from datapipe.plan.steps import AggregateStep, AggregationSpec, GroupStep
from datapipe.runtime import RunContext
from datapipe.transforms.base import RowTransform
from datapipe.transforms.expression import (
    Number,
    checked_add,
    checked_divide,
    require_finite_number,
)

__all__ = ["make_group_aggregate_transform"]

_GroupKey: TypeAlias = tuple[tuple[str, object], ...]
_SUPPORTED_OPERATIONS: frozenset[str] = frozenset(
    {"count", "sum", "min", "max", "average"}
)


@dataclass(frozen=True, slots=True)
class _CountAcc:
    count: int = 0


@dataclass(frozen=True, slots=True)
class _SumAcc:
    total: Number | None = None


@dataclass(frozen=True, slots=True)
class _MinAcc:
    value: Number | None = None


@dataclass(frozen=True, slots=True)
class _MaxAcc:
    value: Number | None = None


@dataclass(frozen=True, slots=True)
class _AverageAcc:
    total: Number | None = None
    count: int = 0


_Accumulator: TypeAlias = _CountAcc | _SumAcc | _MinAcc | _MaxAcc | _AverageAcc


def _validate_step_index(step_index: int, field_name: str) -> int:
    if isinstance(step_index, bool) or not isinstance(step_index, int):
        raise TypeError(
            f"{field_name} must be an int (not bool), got {type(step_index).__name__}"
        )
    if step_index < 1:
        raise ValueError(f"{field_name} must be >= 1, got {step_index}")
    return step_index


def _group_key_part(val: Scalar) -> tuple[str, object]:
    """Build a typed key token distinguishing bool, int, float, str, and None."""
    return (type(val).__qualname__, val)


def _initial_accumulator(spec: AggregationSpec) -> _Accumulator:
    """Create the initial immutable empty accumulator for one aggregation spec."""
    if spec.operation == "count":
        return _CountAcc()
    if spec.operation == "sum":
        return _SumAcc()
    if spec.operation == "min":
        return _MinAcc()
    if spec.operation == "max":
        return _MaxAcc()
    if spec.operation == "average":
        return _AverageAcc()
    raise AssertionError(f"Unsupported aggregate operation: {spec.operation!r}")


def _extract_group_key(
    record: Record,
    by: tuple[str, ...],
) -> tuple[_GroupKey, tuple[Scalar, ...]]:
    """Validate and extract typed group key and display values for one record."""
    key_parts: list[tuple[str, object]] = []
    group_values: list[Scalar] = []
    for col in by:
        if col not in record.data:
            raise DataError(
                f"Group column {col!r} missing in record",
                reason="missing_column",
                origin=record.origin,
            )
        val = record.data[col]
        key_parts.append(_group_key_part(val))
        group_values.append(val)
    return tuple(key_parts), tuple(group_values)


def _advance_accumulator(
    spec: AggregationSpec,
    acc: _Accumulator,
    record: Record,
) -> _Accumulator:
    """Compute the next immutable accumulator state without mutating existing state."""
    if spec.operation == "count":
        assert isinstance(acc, _CountAcc)
        return _CountAcc(acc.count + 1)

    assert spec.column is not None
    col = spec.column
    if col not in record.data:
        raise DataError(
            f"Aggregate column {col!r} missing in record",
            reason="missing_column",
            origin=record.origin,
        )

    num = require_finite_number(record.data[col], origin=record.origin, field=col)

    if spec.operation == "sum":
        assert isinstance(acc, _SumAcc)
        if acc.total is None:
            return _SumAcc(num)
        return _SumAcc(checked_add(acc.total, num, origin=record.origin))

    if spec.operation == "min":
        assert isinstance(acc, _MinAcc)
        if acc.value is None or num < acc.value:
            return _MinAcc(num)
        return acc

    if spec.operation == "max":
        assert isinstance(acc, _MaxAcc)
        if acc.value is None or num > acc.value:
            return _MaxAcc(num)
        return acc

    if spec.operation == "average":
        assert isinstance(acc, _AverageAcc)
        new_total = (
            num
            if acc.total is None
            else checked_add(acc.total, num, origin=record.origin)
        )
        return _AverageAcc(total=new_total, count=acc.count + 1)

    raise AssertionError(f"Unsupported aggregate operation: {spec.operation!r}")


def _compute_next_accumulators(
    record: Record,
    specs: tuple[AggregationSpec, ...],
    current_accs: tuple[_Accumulator, ...],
) -> tuple[_Accumulator, ...]:
    """Transactionally compute all updated accumulators in local variables."""
    next_accs: list[_Accumulator] = []
    for spec, acc in zip(specs, current_accs, strict=True):
        next_accs.append(_advance_accumulator(spec, acc, record))
    return tuple(next_accs)


def _finalize_accumulator(spec: AggregationSpec, acc: _Accumulator) -> Scalar:
    """Finalize one populated accumulator into its output scalar value."""
    if spec.operation == "count":
        assert isinstance(acc, _CountAcc)
        return acc.count
    if spec.operation == "sum":
        assert isinstance(acc, _SumAcc)
        assert acc.total is not None
        return acc.total
    if spec.operation == "min":
        assert isinstance(acc, _MinAcc)
        assert acc.value is not None
        return acc.value
    if spec.operation == "max":
        assert isinstance(acc, _MaxAcc)
        assert acc.value is not None
        return acc.value
    if spec.operation == "average":
        assert isinstance(acc, _AverageAcc)
        assert acc.total is not None and acc.count > 0
        return checked_divide(acc.total, acc.count)
    raise AssertionError(f"Unsupported aggregate operation: {spec.operation!r}")


def _validate_steps_before_data(
    group_step: GroupStep,
    aggregate_step: AggregateStep,
    aggregate_step_index: int,
) -> None:
    """Verify structural invariants and output column uniqueness before reading data."""
    if not isinstance(group_step, GroupStep):
        raise TypeError(
            f"group_step must be a GroupStep, got {type(group_step).__name__}"
        )
    if not isinstance(aggregate_step, AggregateStep):
        raise TypeError(
            f"aggregate_step must be an AggregateStep, got {type(aggregate_step).__name__}"
        )

    agg_path = f"steps[{aggregate_step_index - 1}].aggregate"
    if not group_step.by:
        raise PlanError(f"{agg_path}: group.by must not be empty")
    if len(set(group_step.by)) != len(group_step.by):
        raise PlanError(f"{agg_path}: group.by contains duplicate columns")
    if not aggregate_step.aggregations:
        raise PlanError(f"{agg_path}: aggregate must declare at least one operation")

    for spec in aggregate_step.aggregations:
        if spec.operation not in _SUPPORTED_OPERATIONS:
            raise PlanError(
                f"{agg_path}: unsupported aggregate operation {spec.operation!r}"
            )
        if spec.operation == "count" and spec.column is not None:
            raise PlanError(
                f"{agg_path}: operation 'count' does not accept 'column'"
            )
        if spec.operation != "count" and spec.column is None:
            raise PlanError(
                f"{agg_path}: operation {spec.operation!r} requires 'column'"
            )

    check_group_aggregate_output(group_step, aggregate_step, agg_path)


def _group_aggregate_stream(
    upstream: Iterator[Record],
    context: RunContext,
    *,
    group_step: GroupStep,
    aggregate_step: AggregateStep,
    group_step_index: int,
    aggregate_step_index: int,
) -> Iterator[Record]:
    """Consume upstream into transactional group accumulators and emit after EOF."""
    group_context = context.child_for_step(group_step_index, "group")
    aggregate_context = context.child_for_step(aggregate_step_index, "aggregate")

    groups: dict[_GroupKey, tuple[tuple[Scalar, ...], tuple[_Accumulator, ...]]] = {}
    empty_accumulators: tuple[_Accumulator, ...] = tuple(
        _initial_accumulator(spec) for spec in aggregate_step.aggregations
    )

    try:
        for record in upstream:
            try:
                gkey, group_values = _extract_group_key(record, group_step.by)
            except DataError as error:
                if group_context.mode != "skip":
                    raise
                group_context.report_skip_once(error, record=record)
                continue

            existing = groups.get(gkey)
            current_accs = (
                existing[1] if existing is not None else empty_accumulators
            )
            try:
                next_accs = _compute_next_accumulators(
                    record,
                    aggregate_step.aggregations,
                    current_accs,
                )
            except DataError as error:
                if aggregate_context.mode != "skip":
                    raise
                aggregate_context.report_skip_once(error, record=record)
                continue

            if existing is None:
                groups[gkey] = (group_values, next_accs)
            else:
                groups[gkey] = (existing[0], next_accs)

        for group_position, (group_values, accumulators) in enumerate(
            groups.values(), start=1
        ):
            row_out: dict[str, Scalar] = dict(
                zip(group_step.by, group_values, strict=True)
            )
            for spec, acc in zip(
                aggregate_step.aggregations, accumulators, strict=True
            ):
                row_out[spec.alias] = _finalize_accumulator(spec, acc)
            yield Record.synthetic(
                row_out,
                step_index=aggregate_step_index,
                group_position=group_position,
            )
    finally:
        close = getattr(upstream, "close", None)
        if callable(close):
            close()


def make_group_aggregate_transform(
    group_step: GroupStep,
    aggregate_step: AggregateStep,
    group_step_index: int,
    aggregate_step_index: int | None = None,
) -> RowTransform:
    """Build a fused group+aggregate transform with transactional per-group accumulators.

    Parameters
    ----------
    group_step:
        Validated ``GroupStep`` declaring grouping key columns.
    aggregate_step:
        Validated ``AggregateStep`` immediately following ``group_step``.
    group_step_index:
        1-based step index of the ``group`` step in the pipeline.
    aggregate_step_index:
        1-based step index of the ``aggregate`` step (defaults to ``group_step_index + 1``).
    """
    validated_group_index = _validate_step_index(group_step_index, "group_step_index")
    validated_agg_index = (
        validated_group_index + 1
        if aggregate_step_index is None
        else _validate_step_index(aggregate_step_index, "aggregate_step_index")
    )
    if validated_agg_index <= validated_group_index:
        raise ValueError(
            "aggregate_step_index must be greater than group_step_index, "
            f"got group={validated_group_index}, aggregate={validated_agg_index}"
        )

    _validate_steps_before_data(group_step, aggregate_step, validated_agg_index)

    def _transform(
        upstream: Iterator[Record],
        context: RunContext,
    ) -> Iterator[Record]:
        if not isinstance(context, RunContext):
            raise TypeError(
                f"context must be a RunContext, got {type(context).__name__}"
            )
        return _group_aggregate_stream(
            upstream,
            context,
            group_step=group_step,
            aggregate_step=aggregate_step,
            group_step_index=validated_group_index,
            aggregate_step_index=validated_agg_index,
        )

    return _transform
