"""Restricted arithmetic expression parser, finite numeric helpers, and calculate factory."""

from __future__ import annotations

import ast
import math
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from typing import Protocol, TypeAlias

from datapipe.errors import DataError, PlanError
from datapipe.model import Origin, Record, Scalar
from datapipe.runtime import RunContext, process_records
from datapipe.transforms.base import RowTransform

Number: TypeAlias = int | float

_ALLOWED_BINOPS: tuple[type[ast.operator], ...] = (
    ast.Add,
    ast.Sub,
    ast.Mult,
    ast.Div,
)

__all__ = [
    "CalculateStepProtocol",
    "CompiledExpression",
    "Number",
    "checked_add",
    "checked_divide",
    "checked_multiply",
    "checked_subtract",
    "make_calculate_transform",
    "parse_expression",
    "require_finite_number",
]


class CalculateStepProtocol(Protocol):
    """Structural contract expected from a validated calculate step (B1 CalculateStep)."""

    @property
    def column(self) -> str: ...

    @property
    def expression(self) -> CompiledExpression: ...


def require_finite_number(
    value: object,
    *,
    origin: Origin | None = None,
    field: str | None = None,
) -> Number:
    """Validate that value is a finite int or float (never bool, None, or str)."""
    subject = f"Column {field!r}" if field is not None else "Value"
    if isinstance(value, bool):
        raise DataError(
            f"{subject} must be int or float, not bool",
            reason="invalid_number",
            origin=origin,
        )
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise DataError(
                f"{subject} must be a finite float, got {value!r}",
                reason="non_finite_number",
                origin=origin,
            )
        return value
    raise DataError(
        f"{subject} must be int or float, got {type(value).__name__}",
        reason="invalid_number",
        origin=origin,
    )


def _ensure_finite_result(
    result: Number,
    *,
    operation: str,
    origin: Origin | None = None,
) -> Number:
    """Verify that a computed numeric result is finite."""
    if isinstance(result, float) and not math.isfinite(result):
        raise DataError(
            f"Arithmetic {operation} produced non-finite result: {result!r}",
            reason="non_finite_result",
            origin=origin,
        )
    return result


def checked_add(
    left: object,
    right: object,
    *,
    origin: Origin | None = None,
) -> Number:
    """Add two finite numbers, preserving int for int+int and rejecting overflow/inf."""
    lhs = require_finite_number(left, origin=origin)
    rhs = require_finite_number(right, origin=origin)
    try:
        result = lhs + rhs
    except OverflowError as exc:
        raise DataError(
            "Arithmetic overflow during addition",
            reason="non_finite_result",
            origin=origin,
        ) from exc
    return _ensure_finite_result(result, operation="addition", origin=origin)


def checked_subtract(
    left: object,
    right: object,
    *,
    origin: Origin | None = None,
) -> Number:
    """Subtract two finite numbers, preserving int for int-int and rejecting overflow/inf."""
    lhs = require_finite_number(left, origin=origin)
    rhs = require_finite_number(right, origin=origin)
    try:
        result = lhs - rhs
    except OverflowError as exc:
        raise DataError(
            "Arithmetic overflow during subtraction",
            reason="non_finite_result",
            origin=origin,
        ) from exc
    return _ensure_finite_result(result, operation="subtraction", origin=origin)


def checked_multiply(
    left: object,
    right: object,
    *,
    origin: Origin | None = None,
) -> Number:
    """Multiply two finite numbers, preserving int for int*int and rejecting overflow/inf."""
    lhs = require_finite_number(left, origin=origin)
    rhs = require_finite_number(right, origin=origin)
    try:
        result = lhs * rhs
    except OverflowError as exc:
        raise DataError(
            "Arithmetic overflow during multiplication",
            reason="non_finite_result",
            origin=origin,
        ) from exc
    return _ensure_finite_result(
        result, operation="multiplication", origin=origin
    )


def checked_divide(
    left: object,
    right: object,
    *,
    origin: Origin | None = None,
) -> float:
    """Divide two finite numbers, always returning a finite float."""
    lhs = require_finite_number(left, origin=origin)
    rhs = require_finite_number(right, origin=origin)
    if rhs == 0:
        raise DataError(
            "Division by zero",
            reason="division_by_zero",
            origin=origin,
        )
    try:
        result = lhs / rhs
    except OverflowError as exc:
        raise DataError(
            "Arithmetic overflow during division",
            reason="non_finite_result",
            origin=origin,
        ) from exc
    if not math.isfinite(result):
        raise DataError(
            f"Arithmetic division produced non-finite result: {result!r}",
            reason="non_finite_result",
            origin=origin,
        )
    return result


def _checked_negate(
    value: object,
    *,
    origin: Origin | None = None,
) -> Number:
    """Negate a finite number, preserving int vs float."""
    num = require_finite_number(value, origin=origin)
    return _ensure_finite_result(-num, operation="negation", origin=origin)


def _validate_ast_node(
    node: ast.AST,
    config_path: str,
    names: set[str],
) -> None:
    """Recursively enforce the strict AST allowlist for arithmetic expressions."""
    if isinstance(node, ast.BinOp):
        if type(node.op) not in _ALLOWED_BINOPS:
            raise PlanError(
                f"{config_path}: disallowed binary operator {type(node.op).__name__}"
            )
        _validate_ast_node(node.left, config_path, names)
        _validate_ast_node(node.right, config_path, names)
        return

    if isinstance(node, ast.UnaryOp):
        if type(node.op) is not ast.USub:
            raise PlanError(
                f"{config_path}: disallowed unary operator {type(node.op).__name__}"
            )
        _validate_ast_node(node.operand, config_path, names)
        return

    if isinstance(node, ast.Name):
        if not isinstance(node.ctx, ast.Load):
            raise PlanError(f"{config_path}: invalid identifier context")
        identifier = node.id
        if not identifier:
            raise PlanError(f"{config_path}: empty column identifier")
        if identifier.startswith("__") and identifier.endswith("__"):
            raise PlanError(
                f"{config_path}: disallowed dunder identifier {identifier!r}"
            )
        names.add(identifier)
        return

    if isinstance(node, ast.Constant):
        value = node.value
        if isinstance(value, bool):
            raise PlanError(
                f"{config_path}: boolean literals are not allowed in expressions"
            )
        if isinstance(value, int):
            return
        if isinstance(value, float):
            if not math.isfinite(value):
                raise PlanError(
                    f"{config_path}: numeric literal must be finite, got {value!r}"
                )
            return
        raise PlanError(
            f"{config_path}: disallowed literal of type {type(value).__name__}"
        )

    raise PlanError(
        f"{config_path}: disallowed expression construct {type(node).__name__}"
    )


def _eval_ast_node(
    node: ast.expr,
    mapping: Mapping[str, Scalar],
    origin: Origin | None,
) -> Number:
    """Synchronously evaluate a validated arithmetic AST node against mapping."""
    if isinstance(node, ast.Constant):
        # Already validated as finite non-bool int | float during parse_expression.
        return node.value  # type: ignore[return-value]

    if isinstance(node, ast.Name):
        if node.id not in mapping:
            raise DataError(
                f"Missing column {node.id!r} required by expression",
                reason="missing_column",
                origin=origin,
            )
        return require_finite_number(
            mapping[node.id], origin=origin, field=node.id
        )

    if isinstance(node, ast.UnaryOp):
        operand = _eval_ast_node(node.operand, mapping, origin)
        return _checked_negate(operand, origin=origin)

    if isinstance(node, ast.BinOp):
        left = _eval_ast_node(node.left, mapping, origin)
        right = _eval_ast_node(node.right, mapping, origin)
        op_type = type(node.op)
        if op_type is ast.Add:
            return checked_add(left, right, origin=origin)
        if op_type is ast.Sub:
            return checked_subtract(left, right, origin=origin)
        if op_type is ast.Mult:
            return checked_multiply(left, right, origin=origin)
        if op_type is ast.Div:
            return checked_divide(left, right, origin=origin)

    raise AssertionError(f"Unexpected validated AST node: {type(node).__name__}")


@dataclass(frozen=True, slots=True)
class CompiledExpression:
    """Immutable, pre-validated arithmetic expression ready for synchronous evaluation."""

    source: str
    column_names: frozenset[str]
    _body: ast.expr = field(repr=False, compare=False)

    def evaluate(
        self,
        data: Record | Mapping[str, Scalar],
        *,
        origin: Origin | None = None,
    ) -> Number:
        """Evaluate this expression synchronously against a Record or flat Mapping."""
        if isinstance(data, Record):
            mapping = data.data
            resolved_origin = origin if origin is not None else data.origin
        elif isinstance(data, Mapping):
            mapping = data
            resolved_origin = origin
        else:
            raise TypeError(
                "CompiledExpression.evaluate expects Record or Mapping, "
                f"got {type(data).__name__}"
            )
        return _eval_ast_node(self._body, mapping, resolved_origin)


def parse_expression(
    expression: object,
    config_path: str,
) -> CompiledExpression:
    """Parse and validate a restricted arithmetic expression before opening any data."""
    if not isinstance(config_path, str) or not config_path.strip():
        raise ValueError("config_path must be a non-empty string")
    if not isinstance(expression, str) or not expression.strip():
        raise PlanError(
            f"{config_path}: expression must be a non-empty string"
        )

    try:
        parsed = ast.parse(expression, mode="eval")
    except (SyntaxError, ValueError) as exc:
        detail = exc.msg if isinstance(exc, SyntaxError) else str(exc)
        raise PlanError(
            f"{config_path}: invalid expression syntax: {detail}"
        ) from exc
    except RecursionError as exc:
        raise PlanError(
            f"{config_path}: expression is too deeply nested"
        ) from exc

    if not isinstance(parsed, ast.Expression):
        raise PlanError(
            f"{config_path}: expected expression root, got {type(parsed).__name__}"
        )

    names: set[str] = set()
    try:
        _validate_ast_node(parsed.body, config_path, names)
    except RecursionError as exc:
        raise PlanError(
            f"{config_path}: expression is too deeply nested"
        ) from exc

    return CompiledExpression(
        source=expression,
        column_names=frozenset(names),
        _body=parsed.body,
    )


def make_calculate_transform(
    step: CalculateStepProtocol,
    step_index: int,
) -> RowTransform:
    """Build a lazy RowTransform appending the computed column to the end of each Record."""
    if not isinstance(step_index, int) or isinstance(step_index, bool):
        raise TypeError(
            f"step_index must be an int (not bool), got {type(step_index).__name__}"
        )
    if step_index < 1:
        raise ValueError(f"step_index must be >= 1, got {step_index}")

    target_column = getattr(step, "column", None)
    if not isinstance(target_column, str) or not target_column.strip():
        raise ValueError("Calculate step must have a non-empty string 'column'")

    compiled = getattr(step, "expression", None)
    if not isinstance(compiled, CompiledExpression):
        raise TypeError(
            "Calculate step 'expression' must be a CompiledExpression"
        )

    def _apply(record: Record) -> Record:
        if target_column in record.data:
            raise DataError(
                f"Target column {target_column!r} already exists in record",
                reason="column_collision",
                origin=record.origin,
            )
        value = compiled.evaluate(record)
        updated = dict(record.data)
        updated[target_column] = value
        return record.with_data(updated)

    def _transform(
        upstream: Iterator[Record],
        context: RunContext,
    ) -> Iterator[Record]:
        return process_records(upstream, context, _apply)

    return _transform
