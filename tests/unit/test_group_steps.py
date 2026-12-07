"""Unit tests for B4 fused group + aggregate transform (T09-T12, E08, L05, L08, L09)."""

from __future__ import annotations

from pathlib import Path

import pytest

from datapipe.errors import DataError, PlanError
from datapipe.model import Origin, Record
from datapipe.plan import PlanBuilder, create_builtin_registry
from datapipe.plan.steps import AggregateStep, AggregationSpec, GroupStep
from datapipe.runtime import RunContext
from datapipe.transforms.group_step import make_group_aggregate_transform
from tests.harness import CountingIterator, FakeSource, RaiseOnNext, SpyReporter, SpySink


def _ctx(
    mode: str = "strict",
    reporter: SpyReporter | None = None,
) -> RunContext:
    return RunContext.create(mode=mode, reporter=reporter)  # type: ignore[arg-type]


def test_b4_t09_single_and_multi_key_grouping_preserves_first_occurrence_order() -> None:
    group_step = GroupStep(by=("region", "dept"))
    agg_step = AggregateStep(
        aggregations=(
            AggregationSpec(operation="count", column=None, alias="count"),
            AggregationSpec(operation="sum", column="amount", alias="amount_sum"),
        )
    )
    rows = [
        Record({"region": "EU", "dept": "eng", "amount": 100}, origin=Origin("in.csv", 2)),
        Record({"region": "US", "dept": "hr", "amount": 50}, origin=Origin("in.csv", 3)),
        Record({"region": "EU", "dept": "eng", "amount": 250}, origin=Origin("in.csv", 4)),
        Record({"region": "EU", "dept": "hr", "amount": 75}, origin=Origin("in.csv", 5)),
    ]

    transform = make_group_aggregate_transform(group_step, agg_step, 2, 3)
    out = list(transform(iter(rows), _ctx()))

    assert len(out) == 3
    assert [r.origin for r in out] == [
        Origin(source="step:3:aggregate", position=1),
        Origin(source="step:3:aggregate", position=2),
        Origin(source="step:3:aggregate", position=3),
    ]
    assert [dict(r.data) for r in out] == [
        {"region": "EU", "dept": "eng", "count": 2, "amount_sum": 350},
        {"region": "US", "dept": "hr", "count": 1, "amount_sum": 50},
        {"region": "EU", "dept": "hr", "count": 1, "amount_sum": 75},
    ]
    assert list(out[0].data.keys()) == ["region", "dept", "count", "amount_sum"]


def test_b4_t09_null_group_key_and_typed_keys_distinguish_int_float_bool_str() -> None:
    group_step = GroupStep(by=("k",))
    agg_step = AggregateStep(
        aggregations=(AggregationSpec(operation="count", column=None, alias="count"),)
    )
    rows = [
        Record({"k": 1}, origin=Origin("src", 1)),
        Record({"k": 1.0}, origin=Origin("src", 2)),
        Record({"k": True}, origin=Origin("src", 3)),
        Record({"k": "1"}, origin=Origin("src", 4)),
        Record({"k": None}, origin=Origin("src", 5)),
        Record({"k": 1}, origin=Origin("src", 6)),
        Record({"k": None}, origin=Origin("src", 7)),
        Record({"k": False}, origin=Origin("src", 8)),
        Record({"k": 0}, origin=Origin("src", 9)),
        Record({"k": 0.0}, origin=Origin("src", 10)),
    ]

    transform = make_group_aggregate_transform(group_step, agg_step, 1, 2)
    out = list(transform(iter(rows), _ctx()))

    assert len(out) == 8
    observed = [(type(r.data["k"]), r.data["k"], r.data["count"]) for r in out]
    assert observed == [
        (int, 1, 2),
        (float, 1.0, 1),
        (bool, True, 1),
        (str, "1", 1),
        (type(None), None, 2),
        (bool, False, 1),
        (int, 0, 1),
        (float, 0.0, 1),
    ]


def test_b4_t09_empty_input_emits_no_groups_and_no_fake_zero_count() -> None:
    transform = make_group_aggregate_transform(
        GroupStep(by=("dept",)),
        AggregateStep(
            aggregations=(
                AggregationSpec(operation="count", column=None, alias="count"),
                AggregationSpec(operation="sum", column="salary", alias="salary_sum"),
            )
        ),
        1,
        2,
    )
    out = list(transform(iter([]), _ctx()))
    assert out == []


def test_b4_t09_missing_group_column_strict_and_skip_uses_group_step_context() -> None:
    transform = make_group_aggregate_transform(
        GroupStep(by=("dept",)),
        AggregateStep(
            aggregations=(AggregationSpec(operation="count", column=None, alias="count"),)
        ),
        group_step_index=3,
        aggregate_step_index=4,
    )
    rows = [
        Record({"other": "x"}, origin=Origin("src", 1)),
        Record({"dept": "eng"}, origin=Origin("src", 2)),
    ]

    with pytest.raises(DataError) as exc_info:
        list(transform(iter(rows), _ctx("strict")))
    assert exc_info.value.reason == "missing_column"
    assert exc_info.value.origin == Origin("src", 1)

    reporter = SpyReporter()
    ctx_skip = _ctx("skip", reporter=reporter)
    out = list(transform(iter(rows), ctx_skip))
    assert len(out) == 1
    assert dict(out[0].data) == {"dept": "eng", "count": 1}
    assert out[0].origin == Origin("step:4:aggregate", 1)
    assert reporter.as_tuples() == [(3, "group", Origin("src", 1), "missing_column")]
    summary = ctx_skip.finish_summary(Path("out.json"), written=1)
    assert summary.skipped == 1


def test_b4_t10_count_counts_all_rows_and_forbids_column_before_source_next() -> None:
    rows = [
        Record({"service": "api", "msg": None}, origin=Origin("logs.jsonl", 1)),
        Record({"service": "worker", "msg": "ok"}, origin=Origin("logs.jsonl", 2)),
        Record({"service": "api", "msg": "err"}, origin=Origin("logs.jsonl", 3)),
        Record({"service": "worker", "msg": None}, origin=Origin("logs.jsonl", 4)),
    ]
    transform = make_group_aggregate_transform(
        GroupStep(by=("service",)),
        AggregateStep(
            aggregations=(AggregationSpec(operation="count", column=None, alias="count"),)
        ),
        1,
        2,
    )
    out = list(transform(iter(rows), _ctx()))
    assert [dict(r.data) for r in out] == [
        {"service": "api", "count": 2},
        {"service": "worker", "count": 2},
    ]
    assert all(type(r.data["count"]) is int for r in out)

    source = FakeSource(rows)
    with pytest.raises(PlanError):
        PlanBuilder().build(
            [
                {"group": {"by": "service"}},
                {"aggregate": {"operation": "count", "column": "msg"}},
            ],
            create_builtin_registry(),
        )
    with pytest.raises(PlanError):
        make_group_aggregate_transform(
            GroupStep(by=("service",)),
            AggregateStep(
                aggregations=(
                    AggregationSpec(operation="count", column="msg", alias="c"),
                )
            ),
            1,
            2,
        )
    assert source.data_next_count == 0


def test_b4_t11_sum_min_max_average_individually_types_negatives_and_single_item() -> None:
    # sum: int+int stays int, int+float becomes float, negatives and single item work
    sum_transform = make_group_aggregate_transform(
        GroupStep(by=("product",)),
        AggregateStep(
            aggregations=(AggregationSpec(operation="sum", column="total", alias="total"),)
        ),
        1,
        2,
    )
    sum_out = list(
        sum_transform(
            iter(
                [
                    Record({"product": "A", "total": 200}, origin=Origin("s", 1)),
                    Record({"product": "A", "total": 400}, origin=Origin("s", 2)),
                    Record({"product": "B", "total": 600}, origin=Origin("s", 3)),
                    Record({"product": "F", "total": 1}, origin=Origin("s", 4)),
                    Record({"product": "F", "total": 2.5}, origin=Origin("s", 5)),
                    Record({"product": "N", "total": -10}, origin=Origin("s", 6)),
                    Record({"product": "N", "total": -5}, origin=Origin("s", 7)),
                ]
            ),
            _ctx(),
        )
    )
    assert [dict(r.data) for r in sum_out] == [
        {"product": "A", "total": 600},
        {"product": "B", "total": 600},
        {"product": "F", "total": 3.5},
        {"product": "N", "total": -15},
    ]
    assert type(sum_out[0].data["total"]) is int
    assert type(sum_out[1].data["total"]) is int
    assert type(sum_out[2].data["total"]) is float
    assert type(sum_out[3].data["total"]) is int

    # min & max: negative values must not compare against 0; single element preserved
    for op, expected_neg, expected_single in [
        ("min", -20, -3),
        ("max", -5, -3),
    ]:
        t = make_group_aggregate_transform(
            GroupStep(by=("g",)),
            AggregateStep(
                aggregations=(
                    AggregationSpec(operation=op, column="v", alias=f"v_{op}"),  # type: ignore[arg-type]
                )
            ),
            1,
            2,
        )
        res = list(
            t(
                iter(
                    [
                        Record({"g": "neg", "v": -10}, origin=Origin("s", 1)),
                        Record({"g": "neg", "v": -5}, origin=Origin("s", 2)),
                        Record({"g": "neg", "v": -20}, origin=Origin("s", 3)),
                        Record({"g": "one", "v": -3}, origin=Origin("s", 4)),
                    ]
                ),
                _ctx(),
            )
        )
        assert [dict(r.data) for r in res] == [
            {"g": "neg", f"v_{op}": expected_neg},
            {"g": "one", f"v_{op}": expected_single},
        ]

    # average: (1 + 2) / 2 == 1.5, single item -> float, negative average -> float
    avg_transform = make_group_aggregate_transform(
        GroupStep(by=("g",)),
        AggregateStep(
            aggregations=(
                AggregationSpec(operation="average", column="v", alias="v_average"),
            )
        ),
        1,
        2,
    )
    avg_out = list(
        avg_transform(
            iter(
                [
                    Record({"g": "pair", "v": 1}, origin=Origin("s", 1)),
                    Record({"g": "pair", "v": 2}, origin=Origin("s", 2)),
                    Record({"g": "one", "v": 4}, origin=Origin("s", 3)),
                    Record({"g": "neg", "v": -3}, origin=Origin("s", 4)),
                    Record({"g": "neg", "v": -6}, origin=Origin("s", 5)),
                ]
            ),
            _ctx(),
        )
    )
    assert [dict(r.data) for r in avg_out] == [
        {"g": "pair", "v_average": 1.5},
        {"g": "one", "v_average": 4.0},
        {"g": "neg", "v_average": -4.5},
    ]
    assert all(type(r.data["v_average"]) is float for r in avg_out)


@pytest.mark.parametrize("operation", ["sum", "min", "max", "average"])
@pytest.mark.parametrize("bad_value", [None, True, False, "123"])
def test_b4_t11_numeric_aggregations_reject_non_numeric_and_null(
    operation: str,
    bad_value: object,
) -> None:
    transform = make_group_aggregate_transform(
        GroupStep(by=("dept",)),
        AggregateStep(
            aggregations=(
                AggregationSpec(
                    operation=operation,  # type: ignore[arg-type]
                    column="val",
                    alias="res",
                ),
            )
        ),
        group_step_index=2,
        aggregate_step_index=3,
    )
    bad_record = Record({"dept": "a", "val": bad_value}, origin=Origin("src", 7))  # type: ignore[dict-item]

    with pytest.raises(DataError) as exc_info:
        list(transform(iter([bad_record]), _ctx("strict")))
    assert exc_info.value.reason == "invalid_number"
    assert exc_info.value.origin == Origin("src", 7)

    reporter = SpyReporter()
    ctx_skip = _ctx("skip", reporter=reporter)
    out = list(transform(iter([bad_record]), ctx_skip))
    assert out == []
    assert reporter.as_tuples() == [(3, "aggregate", Origin("src", 7), "invalid_number")]


def test_b4_t11_missing_aggregate_column_and_overflow_use_aggregate_context() -> None:
    transform = make_group_aggregate_transform(
        GroupStep(by=("dept",)),
        AggregateStep(
            aggregations=(AggregationSpec(operation="sum", column="val", alias="s"),)
        ),
        group_step_index=4,
        aggregate_step_index=5,
    )

    missing_rec = Record({"dept": "a"}, origin=Origin("src", 1))
    with pytest.raises(DataError) as exc_missing:
        list(transform(iter([missing_rec]), _ctx("strict")))
    assert exc_missing.value.reason == "missing_column"

    overflow_rows = [
        Record({"dept": "a", "val": 1e308}, origin=Origin("src", 2)),
        Record({"dept": "a", "val": 1e308}, origin=Origin("src", 3)),
    ]
    with pytest.raises(DataError) as exc_overflow:
        list(transform(iter(overflow_rows), _ctx("strict")))
    assert exc_overflow.value.reason == "non_finite_result"
    assert exc_overflow.value.origin == Origin("src", 3)

    reporter = SpyReporter()
    ctx_skip = _ctx("skip", reporter=reporter)
    out = list(transform(iter([missing_rec, *overflow_rows]), ctx_skip))
    assert [dict(r.data) for r in out] == [{"dept": "a", "s": 1e308}]
    assert reporter.as_tuples() == [
        (5, "aggregate", Origin("src", 1), "missing_column"),
        (5, "aggregate", Origin("src", 3), "non_finite_result"),
    ]


def test_b4_t12_multiple_aggregations_order_aliases_and_collisions_before_next() -> None:
    plan = PlanBuilder().build(
        [
            {"group": {"by": "dept"}},
            {
                "aggregate": {
                    "operations": [
                        {"operation": "count"},
                        {"column": "salary", "operation": "sum"},
                        {"column": "salary", "operation": "average", "as": "avg_sal"},
                        {"column": "salary", "operation": "min", "as": "low"},
                        {"column": "salary", "operation": "max", "as": "high"},
                    ]
                }
            },
        ],
        create_builtin_registry(),
    )
    group_step, agg_step = plan.steps
    assert isinstance(group_step, GroupStep)
    assert isinstance(agg_step, AggregateStep)

    transform = make_group_aggregate_transform(group_step, agg_step, 1, 2)
    out = list(
        transform(
            iter(
                [
                    Record({"dept": "eng", "salary": 100}, origin=Origin("s", 1)),
                    Record({"dept": "eng", "salary": 200}, origin=Origin("s", 2)),
                    Record({"dept": "hr", "salary": 50}, origin=Origin("s", 3)),
                ]
            ),
            _ctx(),
        )
    )
    assert list(out[0].data.keys()) == [
        "dept",
        "count",
        "salary_sum",
        "avg_sal",
        "low",
        "high",
    ]
    assert [dict(r.data) for r in out] == [
        {
            "dept": "eng",
            "count": 2,
            "salary_sum": 300,
            "avg_sal": 150.0,
            "low": 100,
            "high": 200,
        },
        {
            "dept": "hr",
            "count": 1,
            "salary_sum": 50,
            "avg_sal": 50.0,
            "low": 50,
            "high": 50,
        },
    ]

    # Collisions must fail as PlanError before any source.next() is called
    source = FakeSource([Record({"dept": "eng", "salary": 100})])
    with pytest.raises(PlanError):
        PlanBuilder().build(
            [
                {"group": {"by": "dept"}},
                {"aggregate": {"operation": "count", "as": "dept"}},
            ],
            create_builtin_registry(),
        )
    with pytest.raises(PlanError):
        PlanBuilder().build(
            [
                {"group": {"by": "dept"}},
                {
                    "aggregate": {
                        "operations": [
                            {"column": "salary", "operation": "sum", "as": "dup"},
                            {"column": "salary", "operation": "min", "as": "dup"},
                        ]
                    }
                },
            ],
            create_builtin_registry(),
        )
    with pytest.raises(PlanError):
        make_group_aggregate_transform(
            GroupStep(by=("dept",)),
            AggregateStep(
                aggregations=(
                    AggregationSpec(operation="count", column=None, alias="dept"),
                )
            ),
            1,
            2,
        )
    assert source.data_next_count == 0


def test_b4_e08_transactional_skip_preserves_accumulators_and_first_valid_order() -> None:
    transform = make_group_aggregate_transform(
        GroupStep(by=("dept",)),
        AggregateStep(
            aggregations=(
                AggregationSpec(operation="count", column=None, alias="cnt"),
                AggregationSpec(operation="sum", column="a", alias="a_sum"),
                AggregationSpec(operation="sum", column="b", alias="b_sum"),
                AggregationSpec(operation="average", column="b", alias="b_avg"),
            )
        ),
        group_step_index=2,
        aggregate_step_index=3,
    )
    rows = [
        # Group "A" first row fails on 3rd agg -> must NOT create group "A" yet
        Record({"dept": "A", "a": 10, "b": "bad"}, origin=Origin("src", 1)),
        # Group "B" first valid row -> becomes position 1
        Record({"dept": "B", "a": 10, "b": 100}, origin=Origin("src", 2)),
        # Group "B" row 2: count & a_sum succeed, b_sum fails -> must NOT mutate cnt or a_sum!
        Record({"dept": "B", "a": 999, "b": None}, origin=Origin("src", 3)),
        # Group "B" row 3: valid -> final B must have cnt=2, a_sum=40, b_sum=300, b_avg=150.0
        Record({"dept": "B", "a": 30, "b": 200}, origin=Origin("src", 4)),
        # Group "C" only row fails -> must never be emitted
        Record({"dept": "C", "a": 5, "b": True}, origin=Origin("src", 5)),
        # Group "A" now gets its first valid row -> becomes position 2 (after "B")
        Record({"dept": "A", "a": 7, "b": 14}, origin=Origin("src", 6)),
    ]

    reporter = SpyReporter()
    ctx_skip = _ctx("skip", reporter=reporter)
    out = list(transform(iter(rows), ctx_skip))

    assert [r.origin for r in out] == [
        Origin("step:3:aggregate", 1),
        Origin("step:3:aggregate", 2),
    ]
    assert [dict(r.data) for r in out] == [
        {"dept": "B", "cnt": 2, "a_sum": 40, "b_sum": 300, "b_avg": 150.0},
        {"dept": "A", "cnt": 1, "a_sum": 7, "b_sum": 14, "b_avg": 14.0},
    ]
    assert reporter.as_tuples() == [
        (3, "aggregate", Origin("src", 1), "invalid_number"),
        (3, "aggregate", Origin("src", 3), "invalid_number"),
        (3, "aggregate", Origin("src", 5), "invalid_number"),
    ]
    summary = ctx_skip.finish_summary(Path("out.json"), written=2)
    assert summary.skipped == 3


def test_b4_e08_overflow_in_second_accumulator_leaves_first_unchanged_in_skip() -> None:
    transform = make_group_aggregate_transform(
        GroupStep(by=("g",)),
        AggregateStep(
            aggregations=(
                AggregationSpec(operation="count", column=None, alias="cnt"),
                AggregationSpec(operation="sum", column="big", alias="big_sum"),
            )
        ),
        1,
        2,
    )
    rows = [
        Record({"g": "x", "big": 1e308}, origin=Origin("src", 1)),
        Record({"g": "x", "big": 1e308}, origin=Origin("src", 2)),
    ]
    reporter = SpyReporter()
    out = list(transform(iter(rows), _ctx("skip", reporter=reporter)))
    assert [dict(r.data) for r in out] == [{"g": "x", "cnt": 1, "big_sum": 1e308}]
    assert reporter.as_tuples() == [(2, "aggregate", Origin("src", 2), "non_finite_result")]


def test_b4_l05_l08_l09_blocking_until_eof_downstream_close_and_upstream_errors() -> None:
    transform = make_group_aggregate_transform(
        GroupStep(by=("g",)),
        AggregateStep(
            aggregations=(AggregationSpec(operation="count", column=None, alias="cnt"),)
        ),
        1,
        2,
    )

    # 1. Construction and stream creation do not pull data; first output consumes all upstream (L05)
    source = FakeSource(
        [
            Record({"g": "a"}, origin=Origin("s", 1)),
            Record({"g": "b"}, origin=Origin("s", 2)),
            Record({"g": "a"}, origin=Origin("s", 3)),
        ]
    )
    stream = transform(source.read(), _ctx())
    assert source.data_next_count == 0

    first = next(stream)
    assert source.exhausted is True
    assert dict(first.data) == {"g": "a", "cnt": 2}
    assert first.origin == Origin("step:2:aggregate", 1)

    # 2. Downstream early close and downstream exception close upstream without skipping (L09)
    stream.close()
    assert source.closed is True

    downstream_err = DataError("sink boom", reason="sink_failure", origin=Origin("step:2:aggregate", 1))
    source_for_sink = FakeSource(
        [
            Record({"g": "a"}, origin=Origin("s", 1)),
            Record({"g": "b"}, origin=Origin("s", 2)),
        ]
    )
    reporter_sink = SpyReporter()
    sink = SpySink(on_item=lambda _rec, _idx: (_ for _ in ()).throw(downstream_err))
    with pytest.raises(DataError) as exc_downstream:
        sink.write_stream(
            transform(source_for_sink.read(), _ctx("skip", reporter=reporter_sink)),
            schema=("g", "cnt"),
        )
    assert exc_downstream.value is downstream_err
    assert reporter_sink.call_count == 0
    assert source_for_sink.closed is True
    assert sink.closed is True

    # 3. Unhandled DataError from next(upstream) must propagate without skip (L08)
    upstream_err = DataError("upstream boom", reason="upstream_failure", origin=Origin("u", 2))
    failing_source = FakeSource(
        [
            Record({"g": "a"}, origin=Origin("u", 1)),
            RaiseOnNext(upstream_err),
        ]
    )
    counting = CountingIterator(failing_source.read())
    reporter = SpyReporter()
    ctx_skip = _ctx("skip", reporter=reporter)

    with pytest.raises(DataError) as exc_info:
        list(transform(counting, ctx_skip))
    assert exc_info.value is upstream_err
    assert reporter.call_count == 0
    assert counting.closed is True
    assert failing_source.closed is True


def test_b4_constructor_validates_indices_and_context_without_pulling() -> None:
    group_step = GroupStep(by=("g",))
    agg_step = AggregateStep(
        aggregations=(AggregationSpec(operation="count", column=None, alias="cnt"),)
    )

    with pytest.raises(TypeError):
        make_group_aggregate_transform(group_step, agg_step, True, 2)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        make_group_aggregate_transform(group_step, agg_step, 0, 1)
    with pytest.raises(ValueError):
        make_group_aggregate_transform(group_step, agg_step, 3, 2)
    with pytest.raises(ValueError):
        make_group_aggregate_transform(group_step, agg_step, 2, 2)

    transform = make_group_aggregate_transform(group_step, agg_step, 1, 2)
    source = FakeSource([Record({"g": "a"})])
    with pytest.raises(TypeError):
        transform(source.read(), "not-a-context")  # type: ignore[arg-type]
    assert source.data_next_count == 0
