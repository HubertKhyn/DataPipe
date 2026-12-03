"""Pure output schema derivation and column collision validation."""

from __future__ import annotations

from collections.abc import Sequence

from datapipe.plan.steps import (
    AggregateStep,
    CalculateStep,
    FilterStep,
    GroupStep,
    LimitStep,
    MapStep,
    PluginDefinition,
    RemoveDuplicatesStep,
    RenameStep,
    SelectStep,
    SortStep,
    ValidatedStep,
    plan_error,
)

__all__ = ["check_group_aggregate_output", "derive_output_schema"]


def check_group_aggregate_output(
    group_step: GroupStep,
    aggregate_step: AggregateStep,
    config_path: str,
) -> tuple[str, ...]:
    """Verify unique output column names (group keys + aliases) and return the output schema."""
    seen: set[str] = set()
    output_columns: list[str] = []

    for key in group_step.by:
        seen.add(key)
        output_columns.append(key)

    for spec in aggregate_step.aggregations:
        if spec.alias in seen:
            raise plan_error(
                config_path,
                f"duplicate aggregate output column {spec.alias!r} (specify a unique 'as' alias)",
            )
        seen.add(spec.alias)
        output_columns.append(spec.alias)

    return tuple(output_columns)


def derive_output_schema(
    initial_schema: tuple[str, ...] | None,
    steps: Sequence[ValidatedStep],
) -> tuple[str, ...] | None:
    """Purely derive the output schema without performing any I/O or reading records."""
    schema: list[str] | None = list(initial_schema) if initial_schema is not None else None
    idx = 0
    total = len(steps)

    while idx < total:
        step = steps[idx]
        step_path = f"steps[{idx}]"

        if isinstance(step, SelectStep):
            if schema is not None:
                available = set(schema)
                for col in step.columns:
                    if col not in available:
                        raise plan_error(
                            f"{step_path}.select",
                            f"column {col!r} does not exist in known schema",
                        )
            schema = list(step.columns)
            idx += 1
            continue

        if isinstance(step, RenameStep):
            if schema is not None:
                if step.column not in schema:
                    raise plan_error(
                        f"{step_path}.rename",
                        f"source column {step.column!r} does not exist in known schema",
                    )
                if step.column != step.to:
                    if step.to in schema:
                        raise plan_error(
                            f"{step_path}.rename",
                            f"target column {step.to!r} already exists in known schema",
                        )
                    pos = schema.index(step.column)
                    schema[pos] = step.to
            idx += 1
            continue

        if isinstance(step, MapStep):
            if schema is not None and step.column not in schema:
                raise plan_error(
                    f"{step_path}.map",
                    f"column {step.column!r} does not exist in known schema",
                )
            idx += 1
            continue

        if isinstance(step, CalculateStep):
            if schema is not None:
                available = set(schema)
                for ref_col in sorted(step.expression.column_names):
                    if ref_col not in available:
                        raise plan_error(
                            f"{step_path}.calculate",
                            f"referenced column {ref_col!r} does not exist in known schema",
                        )
                if step.column in available:
                    raise plan_error(
                        f"{step_path}.calculate",
                        f"target column {step.column!r} already exists in known schema",
                    )
                schema.append(step.column)
            idx += 1
            continue

        if isinstance(step, GroupStep):
            if idx + 1 >= total or not isinstance(steps[idx + 1], AggregateStep):
                raise plan_error(
                    f"{step_path}.group",
                    "step 'group' must be immediately followed by 'aggregate'",
                )
            agg_step = steps[idx + 1]
            agg_path = f"steps[{idx + 1}].aggregate"

            if schema is not None:
                available = set(schema)
                for key in step.by:
                    if key not in available:
                        raise plan_error(
                            f"{step_path}.group",
                            f"group key column {key!r} does not exist in known schema",
                        )
                for spec in agg_step.aggregations:
                    if spec.column is not None and spec.column not in available:
                        raise plan_error(
                            agg_path,
                            f"aggregate column {spec.column!r} does not exist in known schema",
                        )

            schema = list(check_group_aggregate_output(step, agg_step, agg_path))
            idx += 2
            continue

        if isinstance(step, AggregateStep):
            raise plan_error(
                f"{step_path}.aggregate",
                "standalone 'aggregate' step without preceding 'group' is invalid",
            )

        if isinstance(step, PluginDefinition):
            schema = None
            idx += 1
            continue

        if isinstance(step, (FilterStep, RemoveDuplicatesStep, SortStep, LimitStep)):
            if schema is not None:
                available = set(schema)
                if isinstance(step, FilterStep) and step.column not in available:
                    raise plan_error(
                        f"{step_path}.filter",
                        f"column {step.column!r} does not exist in known schema",
                    )
                if isinstance(step, SortStep):
                    for col in step.by:
                        if col not in available:
                            raise plan_error(
                                f"{step_path}.sort",
                                f"column {col!r} does not exist in known schema",
                            )
                if isinstance(step, RemoveDuplicatesStep) and step.by is not None:
                    for col in step.by:
                        if col not in available:
                            raise plan_error(
                                f"{step_path}.remove_duplicates",
                                f"column {col!r} does not exist in known schema",
                            )
            idx += 1
            continue

        raise plan_error(step_path, f"unsupported validated step type: {type(step).__name__}")

    return tuple(schema) if schema is not None else None