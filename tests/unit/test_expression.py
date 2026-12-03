"""Unit tests for datapipe.transforms.expression (A2: T05 and E03)."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import FrozenInstanceError, dataclass
import math
from pathlib import Path
import pytest

from datapipe.errors import DataError, PlanError
from datapipe.model import Origin, Record
from datapipe.runtime import RunContext, SkipEvent
from datapipe.transforms.expression import (
    CompiledExpression,
    checked_add,
    checked_divide,
    checked_multiply,
    checked_subtract,
    make_calculate_transform,
    parse_expression,
    require_finite_number,
)


@dataclass(frozen=True)
class _StubCalculateStep:
    column: str
    expression: CompiledExpression


class _SpyReporter:
    def __init__(self) -> None:
        self.events: list[SkipEvent] = []

    def report_skip(self, event: SkipEvent) -> None:
        self.events.append(event)


class _CountingUpstream(Iterator[Record]):
    def __init__(self, items: list[Record | Exception]) -> None:
        self._items = list(items)
        self._idx = 0
        self.next_calls = 0
        self.close_calls = 0

    def __iter__(self) -> _CountingUpstream:
        return self

    def __next__(self) -> Record:
        self.next_calls += 1
        if self._idx >= len(self._items):
            raise StopIteration
        item = self._items[self._idx]
        self._idx += 1
        if isinstance(item, Exception):
            raise item
        return item

    def close(self) -> None:
        self.close_calls += 1


@pytest.mark.parametrize(
    ("expr", "row", "expected", "expected_type"),
    [
        ("1 + 2 * 3", {}, 7, int),
        ("(1 + 2) * 3", {}, 9, int),
        ("10 - 3 - 2", {}, 5, int),
        ("-(price) * 2", {"price": 10}, -20, int),
        ("-(price) * 2", {"price": 2.5}, -5.0, float),
        ("--price", {"price": 7}, 7, int),
        ("price * quantity", {"price": 100, "quantity": 2}, 200, int),
        ("price * quantity", {"price": 100, "quantity": 2.0}, 200.0, float),
        ("a / b", {"a": 10, "b": 2}, 5.0, float),
        ("a / b", {"a": 10, "b": 4}, 2.5, float),
        ("x-y", {"x": 15, "y": 4}, 11, int),
        ("(-a + b) / (c - 1)", {"a": 2, "b": 8, "c": 4}, 2.0, float),
    ],
)
def test_parse_and_evaluate_valid_arithmetic_expressions(
    expr: str,
    row: dict[str, int | float],
    expected: int | float,
    expected_type: type[int] | type[float],
) -> None:
    compiled = parse_expression(expr, "steps[1].calculate.expression")
    result = compiled.evaluate(row)

    assert result == expected
    assert type(result) is expected_type


def test_compiled_expression_column_names_and_immutability() -> None:
    compiled = parse_expression(
        "price * quantity - discount + price",
        "steps[2].calculate.expression",
    )
    assert compiled.column_names == frozenset({"price", "quantity", "discount"})

    const_expr = parse_expression("1 + 2 * 3", "steps[2].calculate.expression")
    assert const_expr.column_names == frozenset()

    with pytest.raises(FrozenInstanceError):
        compiled.source = "x"  # type: ignore[misc]


def test_evaluate_accepts_record_and_preserves_origin_in_errors() -> None:
    compiled = parse_expression("a / b", "steps[1].calculate.expression")
    origin = Origin("sales.csv", 4)
    rec = Record({"a": 10, "b": 0}, origin=origin)

    with pytest.raises(DataError) as exc_info:
        compiled.evaluate(rec)

    assert exc_info.value.reason == "division_by_zero"
    assert exc_info.value.origin == origin

    with pytest.raises(TypeError, match="Record or Mapping"):
        compiled.evaluate([("a", 1)])  # type: ignore[arg-type]


def test_evaluate_missing_column_and_invalid_operand_types() -> None:
    compiled = parse_expression("a + b", "steps[1].calculate.expression")
    origin = Origin("input.csv", 2)

    with pytest.raises(DataError) as missing_exc:
        compiled.evaluate(Record({"a": 1}, origin=origin))
    assert missing_exc.value.reason == "missing_column"
    assert missing_exc.value.origin == origin

    for bad_val in ("10", True, False, None):
        with pytest.raises(DataError) as bad_exc:
            compiled.evaluate(Record({"a": bad_val, "b": 2}, origin=origin))
        assert bad_exc.value.reason == "invalid_number"
        assert bad_exc.value.origin == origin


@pytest.mark.parametrize(
    ("expr", "row"),
    [
        ("1e308 * 10", {}),
        ("1e308 + 1e308", {}),
        ("(1e308 * 10) / 1e308", {}),
        ("a / 0", {"a": 5}),
        ("a / 0.0", {"a": 5}),
        ("a / (b - b)", {"a": 5, "b": 3}),
        ("big / 1", {"big": 10**400}),
        ("big + 1.0", {"big": 10**400}),
        ("big - 1.0", {"big": 10**400}),
        ("big * 1.0", {"big": 10**400}),
    ],
)
def test_evaluate_rejects_division_by_zero_and_non_finite_intermediates(
    expr: str,
    row: dict[str, int | float],
) -> None:
    compiled = parse_expression(expr, "steps[1].calculate.expression")
    origin = Origin("data.jsonl", 7)

    with pytest.raises(DataError) as exc_info:
        compiled.evaluate(Record(row, origin=origin))

    assert exc_info.value.reason in {"division_by_zero", "non_finite_result"}
    assert exc_info.value.origin == origin


@pytest.mark.parametrize(
    "bad_expr",
    [
        None,
        123,
        True,
        "",
        "   ",
        "import os",
        "from os import system",
        "__import__",
        "__builtins__",
        "__import__('os').system('echo hi')",
        "eval('1 + 1')",
        "abs(x)",
        "x.real",
        "a.b.c",
        "x[0]",
        "a['b']",
        "lambda x: x + 1",
        "[x for x in y]",
        "{x for x in y}",
        "(x for x in y)",
        "{x: x for x in y}",
        "a < b",
        "a == b",
        "a and b",
        "a or b",
        "not a",
        "1 if a else 2",
        "[1, 2]",
        "{'a': 1}",
        "(1, 2)",
        "{1, 2}",
        "'text'",
        "True",
        "False",
        "None",
        "b'bytes'",
        "1j",
        "1e500",
        "a ** 2",
        "a // 2",
        "a % 2",
        "a & b",
        "a | b",
        "a ^ b",
        "a << 1",
        "a >> 1",
        "+a",
        "~a",
        "(1 + 2",
        "1 + 2)",
        "1 +",
        "x = 1",
        "x\x00+1",
    ],
)
def test_parse_expression_rejects_disallowed_or_invalid_constructs_e03(
    bad_expr: object,
) -> None:
    path = "steps[3].calculate.expression"
    with pytest.raises(PlanError, match=r"steps\[3\]\.calculate\.expression") as exc_info:
        parse_expression(bad_expr, path)

    assert not isinstance(exc_info.value, DataError)


def test_parse_expression_rejects_deeply_nested_expression_without_crashing() -> None:
    deep = "(" * 2000 + "1" + ")" * 2000
    with pytest.raises(PlanError, match=r"steps\[1\]\.calculate\.expression"):
        parse_expression(deep, "steps[1].calculate.expression")


def test_numeric_helpers_for_b4_preserve_types_and_enforce_finiteness() -> None:
    origin = Origin("sales.csv", 2)

    assert require_finite_number(5, origin=origin) == 5
    assert type(require_finite_number(5, origin=origin)) is int
    assert require_finite_number(2.5, origin=origin) == 2.5

    for bad in (True, False, None, "5", [1]):
        with pytest.raises(DataError) as exc_info:
            require_finite_number(bad, origin=origin, field="amount")
        assert exc_info.value.reason == "invalid_number"
        assert exc_info.value.origin == origin

    for non_finite in (math.nan, math.inf, -math.inf):
        with pytest.raises(DataError) as exc_info:
            require_finite_number(non_finite, origin=origin)
        assert exc_info.value.reason == "non_finite_number"

    assert checked_add(2, 3) == 5 and type(checked_add(2, 3)) is int
    assert checked_add(2, 3.0) == 5.0 and type(checked_add(2, 3.0)) is float
    assert checked_subtract(5, 2) == 3 and type(checked_subtract(5, 2)) is int
    assert checked_multiply(4, 5) == 20 and type(checked_multiply(4, 5)) is int
    assert checked_divide(6, 2) == 3.0 and type(checked_divide(6, 2)) is float

    with pytest.raises(DataError) as div0:
        checked_divide(1, 0, origin=origin)
    assert div0.value.reason == "division_by_zero"
    assert div0.value.origin == origin

    with pytest.raises(DataError) as overflow_exc:
        checked_divide(10**400, 1, origin=origin)
    assert overflow_exc.value.reason == "non_finite_result"
    assert isinstance(overflow_exc.value.__cause__, OverflowError)

    with pytest.raises(DataError) as bool_exc:
        checked_add(True, 1, origin=origin)
    assert bool_exc.value.reason == "invalid_number"


def test_make_calculate_transform_appends_column_at_end_lazily_and_immutably() -> None:
    expr = parse_expression("price * quantity", "steps[1].calculate.expression")
    step = _StubCalculateStep(column="total", expression=expr)
    transform = make_calculate_transform(step, step_index=1)

    rec1 = Record({"country": "CZ", "price": 100, "quantity": 2}, Origin("s.csv", 2))
    rec2 = Record({"country": "CZ", "price": 200, "quantity": 3}, Origin("s.csv", 3))
    upstream = _CountingUpstream([rec1, rec2])
    ctx = RunContext.create("strict").child_for_step(1, "calculate")

    stream = transform(upstream, ctx)
    assert upstream.next_calls == 0

    out1 = next(stream)
    assert upstream.next_calls == 1
    assert list(out1.data.keys()) == ["country", "price", "quantity", "total"]
    assert out1.data["total"] == 200
    assert type(out1.data["total"]) is int
    assert out1.origin == rec1.origin
    assert "total" not in rec1.data

    out2 = next(stream)
    assert out2.data["total"] == 600
    with pytest.raises(StopIteration):
        next(stream)
    assert upstream.close_calls == 1


def test_make_calculate_transform_collision_and_errors_in_strict_and_skip() -> None:
    expr = parse_expression("a / b", "steps[2].calculate.expression")
    step = _StubCalculateStep(column="ratio", expression=expr)
    transform = make_calculate_transform(step, step_index=2)

    collision_rec = Record({"a": 10, "b": 2, "ratio": 99}, Origin("f.csv", 2))
    div0_rec = Record({"a": 10, "b": 0}, Origin("f.csv", 3))
    missing_rec = Record({"a": 10}, Origin("f.csv", 4))
    bad_type_rec = Record({"a": True, "b": 2}, Origin("f.csv", 5))
    valid_rec = Record({"a": 9, "b": 3}, Origin("f.csv", 6))

    strict_ctx = RunContext.create("strict").child_for_step(2, "calculate")
    with pytest.raises(DataError) as strict_err:
        list(transform(_CountingUpstream([collision_rec]), strict_ctx))
    assert strict_err.value.reason == "column_collision"
    assert strict_err.value.origin == collision_rec.origin

    reporter = _SpyReporter()
    skip_ctx = RunContext.create("skip", reporter=reporter).child_for_step(
        2, "calculate"
    )
    results = list(
        transform(
            _CountingUpstream(
                [collision_rec, div0_rec, missing_rec, bad_type_rec, valid_rec]
            ),
            skip_ctx,
        )
    )

    assert len(results) == 1
    assert results[0] == Record({"a": 9, "b": 3, "ratio": 3.0}, Origin("f.csv", 6))
    assert [e.reason for e in reporter.events] == [
        "column_collision",
        "division_by_zero",
        "missing_column",
        "invalid_number",
    ]
    assert [e.origin for e in reporter.events] == [
        Origin("f.csv", 2),
        Origin("f.csv", 3),
        Origin("f.csv", 4),
        Origin("f.csv", 5),
    ]
    summary = skip_ctx.finish_summary(Path("out.json"), written=1)
    assert summary.skipped == 4


def test_make_calculate_transform_validates_factory_arguments() -> None:
    expr = parse_expression("a + 1", "steps[1].calculate.expression")
    step = _StubCalculateStep(column="b", expression=expr)

    with pytest.raises(TypeError):
        make_calculate_transform(step, step_index=True)
    with pytest.raises(ValueError):
        make_calculate_transform(step, step_index=0)
    with pytest.raises(ValueError):
        make_calculate_transform(_StubCalculateStep(column="  ", expression=expr), 1)
    with pytest.raises(TypeError):
        make_calculate_transform(
            _StubCalculateStep(column="b", expression="a + 1"),  # type: ignore[arg-type]
            1,
        )
