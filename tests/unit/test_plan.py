"""Unit tests for plan validation and output schema derivation (E02, E04, T08)."""

from __future__ import annotations

import pytest

from datapipe.errors import PlanError
from datapipe.plan import (
    PlanBuilder,
    create_builtin_registry,
    derive_output_schema,
)


@pytest.mark.parametrize(
    ("steps", "message"),
    [
        pytest.param(
            [{"aggregate": {"operation": "count"}}],
            "step 'aggregate' must immediately follow 'group'",
            id="aggregate-without-group",
        ),
        pytest.param(
            [{"group": {"by": "dept"}}],
            "trailing 'group' step must be followed by 'aggregate'",
            id="group-without-aggregate",
        ),
        pytest.param(
            [
                {"group": {"by": "dept"}},
                {"limit": {"count": 5}},
            ],
            "step 'group' must be immediately followed by 'aggregate'",
            id="non-aggregate-after-group",
        ),
    ],
)
def test_b1_e02_rejects_invalid_group_aggregate_sequences(
    steps: list[dict[str, object]],
    message: str,
) -> None:
    builder = PlanBuilder()
    registry = create_builtin_registry()

    with pytest.raises(PlanError, match=message):
        builder.build(steps, registry)


@pytest.mark.parametrize("count", [True, False])
def test_b1_e04_rejects_bool_limit_count(count: bool) -> None:
    builder = PlanBuilder()
    registry = create_builtin_registry()

    with pytest.raises(PlanError):
        builder.build([{"limit": {"count": count}}], registry)


def test_b1_t08_derives_output_schema() -> None:
    builder = PlanBuilder()
    registry = create_builtin_registry()
    plan = builder.build(
        [
            {"rename": {"column": "amount", "to": "price"}},
            {"map": {"column": "price", "operation": "to_float"}},
            {"calculate": {"column": "total", "expression": "price * 2"}},
            {"select": {"columns": ["id", "total"]}},
            {"limit": {"count": 10}},
        ],
        registry,
    )

    assert derive_output_schema(("id", "amount"), plan.steps) == ("id", "total")