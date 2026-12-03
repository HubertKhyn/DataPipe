"""Immutable step dataclasses, ValidatedPlan, and low-level parameter validation helpers."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
import math
from typing import Literal, TypeAlias

from datapipe.errors import PlanError
from datapipe.model import Scalar
from datapipe.transforms.base import RowTransform
from datapipe.transforms.expression import CompiledExpression

FilterOperator: TypeAlias = Literal[
    "eq",
    "ne",
    "lt",
    "le",
    "gt",
    "ge",
    "is_null",
    "is_not_null",
]
MapOperation: TypeAlias = Literal[
    "to_int",
    "to_float",
    "to_string",
    "lower",
    "upper",
    "strip",
]
SortDirection: TypeAlias = Literal["asc", "desc"]
AggregateOperation: TypeAlias = Literal["count", "sum", "min", "max", "average"]

__all__ = [
    "AggregateOperation",
    "AggregateStep",
    "AggregationSpec",
    "CalculateStep",
    "FilterOperator",
    "FilterStep",
    "GroupStep",
    "LimitStep",
    "MapOperation",
    "MapStep",
    "PluginDefinition",
    "RemoveDuplicatesStep",
    "RenameStep",
    "SelectStep",
    "SortDirection",
    "SortStep",
    "ValidatedPlan",
    "ValidatedStep",
    "plan_error",
    "reject_unknown_keys",
    "require_finite_scalar",
    "require_mapping",
    "require_non_bool_int",
    "require_non_empty_str",
    "require_unique_column_list",
]


@dataclass(frozen=True, slots=True)
class FilterStep:
    column: str
    operator: FilterOperator
    value: Scalar = None
    has_value: bool = False


@dataclass(frozen=True, slots=True)
class SelectStep:
    columns: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class RenameStep:
    column: str
    to: str


@dataclass(frozen=True, slots=True)
class MapStep:
    column: str
    operation: MapOperation


@dataclass(frozen=True, slots=True)
class CalculateStep:
    column: str
    expression: CompiledExpression


@dataclass(frozen=True, slots=True)
class RemoveDuplicatesStep:
    by: tuple[str, ...] | None = None


@dataclass(frozen=True, slots=True)
class SortStep:
    by: tuple[str, ...]
    direction: SortDirection = "asc"


@dataclass(frozen=True, slots=True)
class GroupStep:
    by: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class AggregationSpec:
    operation: AggregateOperation
    column: str | None
    alias: str


@dataclass(frozen=True, slots=True)
class AggregateStep:
    aggregations: tuple[AggregationSpec, ...]


@dataclass(frozen=True, slots=True)
class LimitStep:
    count: int


@dataclass(frozen=True, slots=True)
class PluginDefinition:
    name: str
    params: Mapping[str, Scalar]
    factory: Callable[[PluginDefinition, int], RowTransform]


ValidatedStep: TypeAlias = (
    FilterStep
    | SelectStep
    | RenameStep
    | MapStep
    | CalculateStep
    | RemoveDuplicatesStep
    | SortStep
    | GroupStep
    | AggregateStep
    | LimitStep
    | PluginDefinition
)


@dataclass(frozen=True, slots=True)
class ValidatedPlan:
    steps: tuple[ValidatedStep, ...]


def plan_error(config_path: str, message: str) -> PlanError:
    """Create a PlanError prefixed with its configuration path."""
    return PlanError(f"{config_path}: {message}")


def require_mapping(raw: object, config_path: str) -> Mapping[object, object]:
    if not isinstance(raw, Mapping):
        raise plan_error(config_path, "expected a mapping of parameters")
    return raw


def reject_unknown_keys(
    mapping: Mapping[object, object],
    allowed_keys: frozenset[str],
    config_path: str,
) -> None:
    for key in mapping:
        if not isinstance(key, str) or key not in allowed_keys:
            raise plan_error(config_path, f"unknown or invalid key {key!r}")


def require_non_empty_str(value: object, config_path: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise plan_error(config_path, "expected a non-empty string")
    return value


def require_non_bool_int(value: object, config_path: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise plan_error(config_path, "expected an integer (not bool)")
    return value


def require_finite_scalar(value: object, config_path: str) -> Scalar:
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise plan_error(config_path, "float value must be finite")
        return value
    raise plan_error(config_path, "expected a flat scalar value")


def require_unique_column_list(
    raw: object,
    config_path: str,
) -> tuple[str, ...]:
    if not isinstance(raw, list) or len(raw) == 0:
        raise plan_error(config_path, "expected a non-empty list of column names")

    seen: set[str] = set()
    result: list[str] = []
    for idx, item in enumerate(raw):
        col = require_non_empty_str(item, f"{config_path}[{idx}]")
        if col in seen:
            raise plan_error(f"{config_path}[{idx}]", f"duplicate column {col!r}")
        seen.add(col)
        result.append(col)
    return tuple(result)