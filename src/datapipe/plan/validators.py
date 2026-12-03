"""Built-in step parameter validators and TransformRegistry factory."""

from __future__ import annotations

from datapipe.plan.steps import (
    AggregateOperation,
    AggregateStep,
    AggregationSpec,
    CalculateStep,
    FilterStep,
    GroupStep,
    LimitStep,
    MapStep,
    RemoveDuplicatesStep,
    RenameStep,
    SelectStep,
    SortDirection,
    SortStep,
    plan_error,
    reject_unknown_keys,
    require_finite_scalar,
    require_mapping,
    require_non_bool_int,
    require_non_empty_str,
    require_unique_column_list,
)
from datapipe.registry import TransformRegistry
from datapipe.transforms.expression import parse_expression

_FILTER_OPERATORS: frozenset[str] = frozenset(
    {"eq", "ne", "lt", "le", "gt", "ge", "is_null", "is_not_null"}
)
_NULLARY_FILTER_OPERATORS: frozenset[str] = frozenset({"is_null", "is_not_null"})
_MAP_OPERATIONS: frozenset[str] = frozenset(
    {"to_int", "to_float", "to_string", "lower", "upper", "strip"}
)
_SORT_DIRECTIONS: frozenset[str] = frozenset({"asc", "desc"})
_AGGREGATE_OPERATIONS: frozenset[str] = frozenset(
    {"count", "sum", "min", "max", "average"}
)

__all__ = ["create_builtin_registry"]


def _validate_filter(raw: object, config_path: str) -> FilterStep:
    mapping = require_mapping(raw, config_path)
    reject_unknown_keys(mapping, frozenset({"column", "operator", "value"}), config_path)

    if "column" not in mapping:
        raise plan_error(config_path, "missing required key 'column'")
    if "operator" not in mapping:
        raise plan_error(config_path, "missing required key 'operator'")

    column = require_non_empty_str(mapping["column"], f"{config_path}.column")
    operator_raw = require_non_empty_str(mapping["operator"], f"{config_path}.operator")
    if operator_raw not in _FILTER_OPERATORS:
        raise plan_error(
            f"{config_path}.operator",
            f"unsupported filter operator {operator_raw!r}",
        )

    has_value = "value" in mapping
    if operator_raw in _NULLARY_FILTER_OPERATORS:
        if has_value:
            raise plan_error(
                f"{config_path}.value",
                f"operator {operator_raw!r} does not accept 'value'",
            )
        return FilterStep(
            column=column,
            operator=operator_raw,  # type: ignore[arg-type]
            value=None,
            has_value=False,
        )

    if not has_value:
        raise plan_error(config_path, f"operator {operator_raw!r} requires 'value'")
    value = require_finite_scalar(mapping["value"], f"{config_path}.value")
    return FilterStep(
        column=column,
        operator=operator_raw,  # type: ignore[arg-type]
        value=value,
        has_value=True,
    )


def _validate_select(raw: object, config_path: str) -> SelectStep:
    mapping = require_mapping(raw, config_path)
    reject_unknown_keys(mapping, frozenset({"columns"}), config_path)

    if "columns" not in mapping:
        raise plan_error(config_path, "missing required key 'columns'")
    columns = require_unique_column_list(mapping["columns"], f"{config_path}.columns")
    return SelectStep(columns=columns)


def _validate_rename(raw: object, config_path: str) -> RenameStep:
    mapping = require_mapping(raw, config_path)
    reject_unknown_keys(mapping, frozenset({"column", "to"}), config_path)

    if "column" not in mapping:
        raise plan_error(config_path, "missing required key 'column'")
    if "to" not in mapping:
        raise plan_error(config_path, "missing required key 'to'")

    column = require_non_empty_str(mapping["column"], f"{config_path}.column")
    to = require_non_empty_str(mapping["to"], f"{config_path}.to")
    return RenameStep(column=column, to=to)


def _validate_map(raw: object, config_path: str) -> MapStep:
    mapping = require_mapping(raw, config_path)
    reject_unknown_keys(mapping, frozenset({"column", "operation"}), config_path)

    if "column" not in mapping:
        raise plan_error(config_path, "missing required key 'column'")
    if "operation" not in mapping:
        raise plan_error(config_path, "missing required key 'operation'")

    column = require_non_empty_str(mapping["column"], f"{config_path}.column")
    operation_raw = require_non_empty_str(mapping["operation"], f"{config_path}.operation")
    if operation_raw not in _MAP_OPERATIONS:
        raise plan_error(
            f"{config_path}.operation",
            f"unsupported map operation {operation_raw!r}",
        )
    return MapStep(column=column, operation=operation_raw)  # type: ignore[arg-type]


def _validate_calculate(raw: object, config_path: str) -> CalculateStep:
    mapping = require_mapping(raw, config_path)
    reject_unknown_keys(mapping, frozenset({"column", "expression"}), config_path)

    if "column" not in mapping:
        raise plan_error(config_path, "missing required key 'column'")
    if "expression" not in mapping:
        raise plan_error(config_path, "missing required key 'expression'")

    column = require_non_empty_str(mapping["column"], f"{config_path}.column")
    expression = parse_expression(mapping["expression"], f"{config_path}.expression")
    return CalculateStep(column=column, expression=expression)


def _validate_remove_duplicates(raw: object, config_path: str) -> RemoveDuplicatesStep:
    mapping = require_mapping(raw, config_path)
    reject_unknown_keys(mapping, frozenset({"by"}), config_path)

    if "by" not in mapping:
        return RemoveDuplicatesStep(by=None)
    by = require_unique_column_list(mapping["by"], f"{config_path}.by")
    return RemoveDuplicatesStep(by=by)


def _validate_sort(raw: object, config_path: str) -> SortStep:
    mapping = require_mapping(raw, config_path)
    reject_unknown_keys(mapping, frozenset({"by", "direction"}), config_path)

    if "by" not in mapping:
        raise plan_error(config_path, "missing required key 'by'")
    by = require_unique_column_list(mapping["by"], f"{config_path}.by")

    if "direction" not in mapping:
        direction: SortDirection = "asc"
    else:
        dir_raw = require_non_empty_str(mapping["direction"], f"{config_path}.direction")
        if dir_raw not in _SORT_DIRECTIONS:
            raise plan_error(
                f"{config_path}.direction",
                f"unsupported sort direction {dir_raw!r} (expected 'asc' or 'desc')",
            )
        direction = dir_raw  # type: ignore[assignment]
    return SortStep(by=by, direction=direction)


def _validate_group(raw: object, config_path: str) -> GroupStep:
    mapping = require_mapping(raw, config_path)
    reject_unknown_keys(mapping, frozenset({"by"}), config_path)

    if "by" not in mapping:
        raise plan_error(config_path, "missing required key 'by'")

    raw_by = mapping["by"]
    if isinstance(raw_by, str):
        col = require_non_empty_str(raw_by, f"{config_path}.by")
        return GroupStep(by=(col,))
    by = require_unique_column_list(raw_by, f"{config_path}.by")
    return GroupStep(by=by)


def _parse_single_aggregation(raw: object, config_path: str) -> AggregationSpec:
    mapping = require_mapping(raw, config_path)
    reject_unknown_keys(mapping, frozenset({"column", "operation", "as"}), config_path)

    if "operation" not in mapping:
        raise plan_error(config_path, "missing required key 'operation'")

    op_raw = require_non_empty_str(mapping["operation"], f"{config_path}.operation")
    if op_raw not in _AGGREGATE_OPERATIONS:
        raise plan_error(
            f"{config_path}.operation",
            f"unsupported aggregate operation {op_raw!r}",
        )
    operation: AggregateOperation = op_raw  # type: ignore[assignment]

    if operation == "count":
        if "column" in mapping:
            raise plan_error(
                f"{config_path}.column",
                "operation 'count' does not accept 'column'",
            )
        column: str | None = None
        default_alias = "count"
    else:
        if "column" not in mapping:
            raise plan_error(config_path, f"operation {operation!r} requires 'column'")
        column = require_non_empty_str(mapping["column"], f"{config_path}.column")
        default_alias = f"{column}_{operation}"

    if "as" in mapping:
        alias = require_non_empty_str(mapping["as"], f"{config_path}.as")
    else:
        alias = default_alias

    return AggregationSpec(operation=operation, column=column, alias=alias)


def _validate_aggregate(raw: object, config_path: str) -> AggregateStep:
    mapping = require_mapping(raw, config_path)

    has_operations = "operations" in mapping
    has_single_keys = any(k in mapping for k in ("column", "operation", "as"))

    if has_operations and has_single_keys:
        raise plan_error(
            config_path,
            "cannot combine 'operations' with single-aggregation keys 'column'/'operation'/'as'",
        )

    if has_operations:
        reject_unknown_keys(mapping, frozenset({"operations"}), config_path)
        raw_ops = mapping["operations"]
        if not isinstance(raw_ops, list) or len(raw_ops) == 0:
            raise plan_error(
                f"{config_path}.operations",
                "expected a non-empty list of aggregations",
            )
        specs = tuple(
            _parse_single_aggregation(item, f"{config_path}.operations[{idx}]")
            for idx, item in enumerate(raw_ops)
        )
        return AggregateStep(aggregations=specs)

    spec = _parse_single_aggregation(mapping, config_path)
    return AggregateStep(aggregations=(spec,))


def _validate_limit(raw: object, config_path: str) -> LimitStep:
    mapping = require_mapping(raw, config_path)
    reject_unknown_keys(mapping, frozenset({"count"}), config_path)

    if "count" not in mapping:
        raise plan_error(config_path, "missing required key 'count'")
    count = require_non_bool_int(mapping["count"], f"{config_path}.count")
    if count < 0:
        raise plan_error(f"{config_path}.count", "limit count must be >= 0")
    return LimitStep(count=count)


def create_builtin_registry() -> TransformRegistry:
    """Create a fresh TransformRegistry populated with all built-in step validators."""
    registry = TransformRegistry()
    registry.register("filter", _validate_filter, is_builtin=True)
    registry.register("select", _validate_select, is_builtin=True)
    registry.register("rename", _validate_rename, is_builtin=True)
    registry.register("map", _validate_map, is_builtin=True)
    registry.register("calculate", _validate_calculate, is_builtin=True)
    registry.register("remove_duplicates", _validate_remove_duplicates, is_builtin=True)
    registry.register("sort", _validate_sort, is_builtin=True)
    registry.register("group", _validate_group, is_builtin=True)
    registry.register("aggregate", _validate_aggregate, is_builtin=True)
    registry.register("limit", _validate_limit, is_builtin=True)
    return registry