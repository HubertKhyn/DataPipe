"""Behavioral, error-boundary, and laziness proofs for B6 (E05, E07, E08, L02, L04, L05, L06, L08)."""

from __future__ import annotations

from collections.abc import Iterator
import json
from pathlib import Path
import pytest
import yaml

from datapipe.config import load_config
from datapipe.errors import ConfigError, DataError, PlanError, PluginError
from datapipe.execution import Runner
from datapipe.model import Origin, Record
from datapipe.plan.steps import (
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
    SortStep,
)
from datapipe.runtime import RunContext, StepSummary
from datapipe.sinks.atomic import TEMP_SUFFIX
from datapipe.transforms.base import RowTransform
from datapipe.transforms.dedup import make_remove_duplicates_transform
from datapipe.transforms.expression import make_calculate_transform, parse_expression
from datapipe.transforms.group_step import make_group_aggregate_transform
from datapipe.transforms.row_steps import (
    make_filter_transform,
    make_limit_transform,
    make_rename_transform,
    make_select_transform,
)
from datapipe.transforms.sort_step import make_sort_transform
from datapipe.transforms.value_steps import make_map_transform
from tests.harness import CountingIterator, FakeSource, RaiseOnNext, SpyReporter


def _write_yaml(
    directory: Path,
    *,
    source: dict[str, str],
    output: dict[str, str],
    steps: list[object],
    mode: str = "strict",
    plugins_dir: str | None = None,
    filename: str = "pipeline.yaml",
) -> Path:
    payload: dict[str, object] = {
        "source": source,
        "mode": mode,
        "steps": steps,
        "output": output,
    }
    if plugins_dir is not None:
        payload["plugins_dir"] = plugins_dir
    cfg_path = directory / filename
    cfg_path.write_text(
        yaml.safe_dump(payload, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return cfg_path


def _all_b_transforms() -> list[tuple[str, RowTransform]]:
    """Build every B-layer RowTransform factory (plus calculate) for uniform boundary checks."""
    return [
        (
            "filter",
            make_filter_transform(
                FilterStep(column="x", operator="eq", value=1, has_value=True), 1
            ),
        ),
        ("select", make_select_transform(SelectStep(columns=("x",)), 1)),
        ("rename", make_rename_transform(RenameStep(column="x", to="y"), 1)),
        ("map", make_map_transform(MapStep(column="x", operation="to_int"), 1)),
        (
            "calculate",
            make_calculate_transform(
                CalculateStep(column="z", expression=parse_expression("x + 1", "steps[0].calculate")),
                1,
            ),
        ),
        (
            "remove_duplicates",
            make_remove_duplicates_transform(RemoveDuplicatesStep(by=("x",)), 1),
        ),
        ("sort", make_sort_transform(SortStep(by=("x",), direction="asc"), 1)),
        ("limit", make_limit_transform(LimitStep(count=5), 1)),
        (
            "group_aggregate",
            make_group_aggregate_transform(
                GroupStep(by=("g",)),
                AggregateStep(
                    aggregations=(
                        AggregationSpec(operation="sum", column="x", alias="x_sum"),
                    )
                ),
                1,
                2,
            ),
        ),
    ]


# ---------------------------------------------------------------------------
# E05: Missing column in every operation (unit + Runner strict/skip)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("step_name", "transform", "expected_step_index", "expected_step_name"),
    [
        pytest.param(
            "filter",
            make_filter_transform(
                FilterStep(column="missing_col", operator="eq", value=1, has_value=True), 1
            ),
            1,
            "filter",
            id="filter",
        ),
        pytest.param(
            "select",
            make_select_transform(SelectStep(columns=("missing_col",)), 1),
            1,
            "select",
            id="select",
        ),
        pytest.param(
            "rename",
            make_rename_transform(RenameStep(column="missing_col", to="new_col"), 1),
            1,
            "rename",
            id="rename",
        ),
        pytest.param(
            "map",
            make_map_transform(MapStep(column="missing_col", operation="to_int"), 1),
            1,
            "map",
            id="map",
        ),
        pytest.param(
            "calculate",
            make_calculate_transform(
                CalculateStep(
                    column="out",
                    expression=parse_expression("missing_col + 1", "steps[0].calculate"),
                ),
                1,
            ),
            1,
            "calculate",
            id="calculate",
        ),
        pytest.param(
            "remove_duplicates",
            make_remove_duplicates_transform(RemoveDuplicatesStep(by=("missing_col",)), 1),
            1,
            "remove_duplicates",
            id="remove_duplicates",
        ),
        pytest.param(
            "sort",
            make_sort_transform(SortStep(by=("missing_col",), direction="asc"), 1),
            1,
            "sort",
            id="sort",
        ),
        pytest.param(
            "group",
            make_group_aggregate_transform(
                GroupStep(by=("missing_col",)),
                AggregateStep(
                    aggregations=(AggregationSpec(operation="count", column=None, alias="cnt"),)
                ),
                1,
                2,
            ),
            1,
            "group",
            id="group",
        ),
        pytest.param(
            "aggregate",
            make_group_aggregate_transform(
                GroupStep(by=("present",)),
                AggregateStep(
                    aggregations=(
                        AggregationSpec(operation="sum", column="missing_col", alias="s"),
                    )
                ),
                1,
                2,
            ),
            2,
            "aggregate",
            id="aggregate",
        ),
    ],
)
def test_b6_e05_missing_column_across_every_operation_strict_and_skip(
    step_name: str,
    transform: RowTransform,
    expected_step_index: int,
    expected_step_name: str,
) -> None:
    origin = Origin("rows.jsonl", 4)
    bad_record = Record({"present": "ok"}, origin=origin)

    # Strict mode raises DataError carrying missing_column reason, column name, and origin.
    strict_ctx = RunContext.create("strict").child_for_step(1, step_name)
    with pytest.raises(DataError) as exc_info:
        list(transform(iter([bad_record]), strict_ctx))
    assert exc_info.value.reason == "missing_column"
    assert exc_info.value.origin == origin
    assert "missing_col" in str(exc_info.value)

    # Skip mode reports exactly one skip event at the detecting step.
    reporter = SpyReporter()
    skip_ctx = RunContext.create("skip", reporter=reporter).child_for_step(1, step_name)
    out = list(transform(iter([bad_record]), skip_ctx))
    assert out == []
    assert reporter.as_tuples() == [
        (expected_step_index, expected_step_name, origin, "missing_column")
    ]
    summary = skip_ctx.finish_summary(Path("out.json"), written=0)
    assert summary.skipped == 1
    assert dict(summary.by_reason) == {"missing_column": 1}


def test_b6_e05_missing_column_in_runner_strict_no_target_skip_exact_summary(
    tmp_path: Path,
) -> None:
    src = tmp_path / "data.jsonl"
    src.write_text(
        "\n".join(
            [
                '{"name": "Ada", "score": 10}',
                '{"name": "Bob"}',
                '{"name": "Lin", "score": 20}',
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    strict_target = tmp_path / "strict_out.json"
    cfg_strict = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "json", "file": "strict_out.json"},
        mode="strict",
        steps=[{"select": {"columns": ["name", "score"]}}],
        filename="strict.yaml",
    )
    with pytest.raises(DataError) as exc_info:
        Runner.execute(load_config(cfg_strict))
    assert exc_info.value.reason == "missing_column"
    assert not strict_target.exists()
    assert list(tmp_path.glob(f"*{TEMP_SUFFIX}")) == []

    reporter = SpyReporter()
    skip_target = tmp_path / "skip_out.json"
    cfg_skip = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "json", "file": "skip_out.json"},
        mode="skip",
        steps=[{"select": {"columns": ["name", "score"]}}],
        filename="skip.yaml",
    )
    summary = Runner.execute(load_config(cfg_skip), reporter=reporter)
    assert summary.written == 2
    assert summary.skipped == 1
    assert summary.by_step == (StepSummary(step_index=1, step_name="select", skipped=1),)
    assert dict(summary.by_reason) == {"missing_column": 1}
    assert reporter.call_count == 1
    assert json.loads(skip_target.read_text(encoding="utf-8")) == [
        {"name": "Ada", "score": 10},
        {"name": "Lin", "score": 20},
    ]


# ---------------------------------------------------------------------------
# E07: Conversions, types, division by zero, and fatal errors never becoming skip
# ---------------------------------------------------------------------------


def test_b6_e07_conversions_types_and_div_zero_match_run_summary_in_skip(
    tmp_path: Path,
) -> None:
    src = tmp_path / "calc.jsonl"
    src.write_text(
        "\n".join(
            [
                '{"raw": "10", "denom": 2}',
                '{"raw": "not_int", "denom": 2}',  # map skip (step 1)
                '{"raw": "20", "denom": 0}',  # calculate /0 skip (step 2)
                '{"raw": "30", "denom": "bad"}',  # calculate invalid_number skip (step 2)
                '{"raw": "40", "denom": 4}',
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    reporter = SpyReporter()
    cfg = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "calc.jsonl"},
        output={"type": "json", "file": "out.json"},
        mode="skip",
        steps=[
            {"map": {"column": "raw", "operation": "to_int"}},
            {"calculate": {"column": "ratio", "expression": "raw / denom"}},
        ],
    )
    summary = Runner.execute(load_config(cfg), reporter=reporter)

    assert summary.written == 2
    assert summary.skipped == 3
    assert reporter.call_count == summary.skipped
    assert summary.by_step == (
        StepSummary(step_index=1, step_name="map", skipped=1),
        StepSummary(step_index=2, step_name="calculate", skipped=2),
    )
    assert dict(summary.by_reason) == {
        "division_by_zero": 1,
        "invalid_conversion": 1,
        "invalid_number": 1,
    }
    assert json.loads((tmp_path / "out.json").read_text(encoding="utf-8")) == [
        {"raw": 10, "denom": 2, "ratio": 5.0},
        {"raw": 40, "denom": 4, "ratio": 10.0},
    ]


def test_b6_e07_config_plan_and_plugin_errors_are_never_skipped_even_in_skip_mode(
    tmp_path: Path,
) -> None:
    (tmp_path / "data.jsonl").write_text('{"x": 1}\n', encoding="utf-8")

    # 1. ConfigError (invalid mode/unknown root key) is fatal.
    bad_cfg = tmp_path / "bad_config.yaml"
    bad_cfg.write_text(
        yaml.safe_dump(
            {
                "source": {"type": "jsonl", "file": "data.jsonl"},
                "mode": "skip",
                "unknown_root": True,
                "steps": [],
                "output": {"type": "json", "file": "out1.json"},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError):
        load_config(bad_cfg)
    assert not (tmp_path / "out1.json").exists()

    # 2. PlanError (forbidden expression construct E03) is fatal even in skip mode.
    reporter_plan = SpyReporter()
    bad_expr_cfg = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "json", "file": "out2.json"},
        mode="skip",
        steps=[{"calculate": {"column": "y", "expression": "__import__('os')"}}],
        filename="bad_expr.yaml",
    )
    with pytest.raises(PlanError):
        Runner.execute(load_config(bad_expr_cfg), reporter=reporter_plan)
    assert reporter_plan.call_count == 0
    assert not (tmp_path / "out2.json").exists()

    # 3. PluginError (broken plugin file) is fatal even in skip mode.
    broken_plugins = tmp_path / "broken_plugins"
    broken_plugins.mkdir()
    (broken_plugins / "bad.py").write_text("raise RuntimeError('import boom')\n", encoding="utf-8")
    reporter_plugin = SpyReporter()
    bad_plugin_cfg = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "json", "file": "out3.json"},
        mode="skip",
        plugins_dir="broken_plugins",
        steps=[],
        filename="bad_plugin.yaml",
    )
    with pytest.raises(PluginError):
        Runner.execute(load_config(bad_plugin_cfg), reporter=reporter_plugin)
    assert reporter_plugin.call_count == 0
    assert not (tmp_path / "out3.json").exists()


# ---------------------------------------------------------------------------
# E08: Sort and group+aggregate discard bad rows BEFORE mutating state
# ---------------------------------------------------------------------------


def test_b6_e08_sort_discards_invalid_rows_before_locking_categories_or_buffering() -> None:
    # Multi-key sort: row 1 has valid int in col 'a' and invalid None in col 'b'.
    # Because row 1 must be rejected BEFORE committing category 'number' for col 'a',
    # subsequent valid string keys in col 'a' MUST succeed!
    transform = make_sort_transform(SortStep(by=("a", "b"), direction="asc"), 1)
    reporter = SpyReporter()
    ctx = RunContext.create("skip", reporter=reporter).child_for_step(1, "sort")

    rows = [
        Record({"a": 1, "b": None}, origin=Origin("s", 1)),  # fails on 'b' -> must not lock 'a'
        Record({"a": "beta", "b": 2}, origin=Origin("s", 2)),
        Record({"a": 999, "b": 1}, origin=Origin("s", 3)),  # mixed type on 'a' -> skipped
        Record({"a": "alpha", "b": True}, origin=Origin("s", 4)),  # bool on 'b' -> skipped
        Record({"a": "alpha", "b": 1}, origin=Origin("s", 5)),
    ]

    out = list(transform(iter(rows), ctx))
    assert [dict(r.data) for r in out] == [
        {"a": "alpha", "b": 1},
        {"a": "beta", "b": 2},
    ]
    assert reporter.as_tuples() == [
        (1, "sort", Origin("s", 1), "invalid_sort_value"),
        (1, "sort", Origin("s", 3), "invalid_sort_value"),
        (1, "sort", Origin("s", 4), "invalid_sort_value"),
    ]


def test_b6_e08_group_aggregate_snapshot_unchanged_after_bad_row_skip() -> None:
    group_step = GroupStep(by=("dept",))
    agg_step = AggregateStep(
        aggregations=(
            AggregationSpec(operation="count", column=None, alias="cnt"),
            AggregationSpec(operation="sum", column="a", alias="a_sum"),
            AggregationSpec(operation="min", column="a", alias="a_min"),
            AggregationSpec(operation="max", column="a", alias="a_max"),
            AggregationSpec(operation="average", column="b", alias="b_avg"),
        )
    )
    good_rows = [
        Record({"dept": "eng", "a": 10, "b": 100}, origin=Origin("s", 1)),
        Record({"dept": "eng", "a": 20, "b": 200}, origin=Origin("s", 4)),
    ]
    rows_with_bad_middle = [
        good_rows[0],
        # count/sum/min/max on 'a' succeed, then average on 'b' fails (None and str)!
        Record({"dept": "eng", "a": -9999, "b": None}, origin=Origin("s", 2)),
        Record({"dept": "eng", "a": 9999, "b": "bad"}, origin=Origin("s", 3)),
        good_rows[1],
    ]

    baseline_out = list(
        make_group_aggregate_transform(group_step, agg_step, 1, 2)(
            iter(good_rows), RunContext.create("strict")
        )
    )

    reporter = SpyReporter()
    skip_out = list(
        make_group_aggregate_transform(group_step, agg_step, 1, 2)(
            iter(rows_with_bad_middle), RunContext.create("skip", reporter=reporter)
        )
    )

    assert skip_out == baseline_out
    assert reporter.as_tuples() == [
        (2, "aggregate", Origin("s", 2), "invalid_number"),
        (2, "aggregate", Origin("s", 3), "invalid_number"),
    ]


# ---------------------------------------------------------------------------
# L02: Filter + downstream limit over an unbounded infinite generator
# ---------------------------------------------------------------------------


def test_b6_l02_filter_with_downstream_limit_stops_on_infinite_generator() -> None:
    def _infinite_records() -> Iterator[Record]:
        i = 1
        while True:
            yield Record({"id": i, "even": i % 2 == 0}, origin=Origin("inf", i))
            i += 1

    counting = CountingIterator(_infinite_records())
    root = RunContext.create("strict")

    filtered = make_filter_transform(
        FilterStep(column="even", operator="eq", value=True, has_value=True), 1
    )(counting, root.child_for_step(1, "filter"))
    limited = make_limit_transform(LimitStep(count=3), 2)(
        filtered, root.child_for_step(2, "limit")
    )

    out = list(limited)

    assert [r.data["id"] for r in out] == [2, 4, 6]
    # Exactly 6 pulls to find ids 2, 4, 6; never pulls id 7.
    assert counting.next_count == 6
    assert counting.closed is True

    # limit: 0 over an infinite generator pulls 0 records and closes upstream.
    counting_zero = CountingIterator(_infinite_records())
    limited_zero = make_limit_transform(LimitStep(count=0), 1)(
        counting_zero, root.child_for_step(1, "limit")
    )
    assert list(limited_zero) == []
    assert counting_zero.next_count == 0
    assert counting_zero.closed is True


# ---------------------------------------------------------------------------
# L04: Sort blocks until EOF before emitting its first record
# ---------------------------------------------------------------------------


def test_b6_l04_sort_blocks_until_full_eof_before_first_output() -> None:
    records = [
        Record({"k": 30}, origin=Origin("s", 1)),
        Record({"k": 10}, origin=Origin("s", 2)),
        Record({"k": 20}, origin=Origin("s", 3)),
        Record({"k": 5}, origin=Origin("s", 4)),
    ]
    source = FakeSource(records)
    transform = make_sort_transform(SortStep(by=("k",), direction="asc"), 1)

    stream = transform(source.read(), RunContext.create("strict").child_for_step(1, "sort"))
    assert source.data_next_count == 0

    first = next(stream)
    assert first.data["k"] == 5
    # Must have consumed all 4 items + EOF StopIteration before yielding the 1st output.
    assert source.exhausted is True
    assert source.data_next_count == 5

    stream.close()
    assert source.closed is True


# ---------------------------------------------------------------------------
# T06 + L05: remove_duplicates (full record, multi-key, typed keys, streaming)
# ---------------------------------------------------------------------------


def test_b6_t06_dedup_full_record_and_multi_key_typed_keys_ignore_origin() -> None:
    # 1. Full record (by=None): column names, column order, and exact types matter; Origin ignored.
    full_rows = [
        Record({"a": 1, "b": "x"}, origin=Origin("s", 1)),
        Record({"a": 1, "b": "x"}, origin=Origin("s", 99)),  # duplicate (different origin)
        Record({"a": 1.0, "b": "x"}, origin=Origin("s", 3)),  # float != int
        Record({"a": True, "b": "x"}, origin=Origin("s", 4)),  # bool != int
        Record({"b": "x", "a": 1}, origin=Origin("s", 5)),  # different column order
        Record({"a": None, "b": "x"}, origin=Origin("s", 6)),
        Record({"a": None, "b": "x"}, origin=Origin("s", 7)),  # duplicate None
    ]
    t_full = make_remove_duplicates_transform(RemoveDuplicatesStep(by=None), 1)
    out_full = list(
        t_full(iter(full_rows), RunContext.create("strict").child_for_step(1, "remove_duplicates"))
    )
    assert out_full == [
        full_rows[0],
        full_rows[2],
        full_rows[3],
        full_rows[4],
        full_rows[5],
    ]
    # First occurrence's origin is preserved.
    assert out_full[0].origin == Origin("s", 1)

    # 2. Multi-key (by=("dept", "code")): keeps first occurrence and distinguishes 1 / 1.0 / True.
    multi_rows = [
        Record({"dept": "eng", "code": 1, "v": "first"}, origin=Origin("s", 1)),
        Record({"dept": "eng", "code": 1, "v": "second"}, origin=Origin("s", 2)),
        Record({"dept": "eng", "code": 1.0, "v": "float"}, origin=Origin("s", 3)),
        Record({"dept": "eng", "code": True, "v": "bool"}, origin=Origin("s", 4)),
        Record({"dept": "hr", "code": 1, "v": "other_dept"}, origin=Origin("s", 5)),
    ]
    t_multi = make_remove_duplicates_transform(
        RemoveDuplicatesStep(by=("dept", "code")), 1
    )
    out_multi = list(
        t_multi(
            iter(multi_rows),
            RunContext.create("strict").child_for_step(1, "remove_duplicates"),
        )
    )
    assert [r.data["v"] for r in out_multi] == ["first", "float", "bool", "other_dept"]

    # 3. CountingIterator proves L05 immediate streaming yield without exhausting input.
    counting = CountingIterator(multi_rows)
    stream = t_multi(
        counting,
        RunContext.create("strict").child_for_step(1, "remove_duplicates"),
    )
    assert counting.next_count == 0
    first = next(stream)
    assert first.data["v"] == "first"
    assert counting.next_count == 1
    assert counting.exhausted is False

    second = next(stream)
    assert second.data["v"] == "float"  # skipped duplicate row 2, did not read rows 4-5
    assert counting.next_count == 3
    assert counting.exhausted is False

    stream.close()
    assert counting.closed is True
    assert counting.next_count == 3


# ---------------------------------------------------------------------------
# L05: Group blocks until EOF vs remove_duplicates streams immediately
# ---------------------------------------------------------------------------


def test_b6_l05_dedup_emits_immediately_while_group_blocks_until_eof() -> None:
    # 1. remove_duplicates emits first unique record immediately without reading ahead.
    dedup_rows = [
        Record({"k": 1}, origin=Origin("s", 1)),
        Record({"k": 1}, origin=Origin("s", 2)),  # duplicate (different origin ignored)
        Record({"k": 1.0}, origin=Origin("s", 3)),  # distinct typed key (float vs int)
        Record({"k": True}, origin=Origin("s", 4)),  # distinct typed key (bool vs int)
        Record({"k": "never_pulled"}, origin=Origin("s", 5)),
    ]
    dedup_source = FakeSource(dedup_rows)
    dedup_stream = make_remove_duplicates_transform(RemoveDuplicatesStep(by=("k",)), 1)(
        dedup_source.read(),
        RunContext.create("strict").child_for_step(1, "remove_duplicates"),
    )
    assert dedup_source.data_next_count == 0

    first = next(dedup_stream)
    assert first == dedup_rows[0]
    assert dedup_source.data_next_count == 1
    assert dedup_source.exhausted is False

    second = next(dedup_stream)
    assert second == dedup_rows[2]  # skipped duplicate row 2, emitted 1.0 immediately
    assert dedup_source.data_next_count == 3
    assert dedup_source.exhausted is False

    third = next(dedup_stream)
    assert third == dedup_rows[3]  # emitted True immediately without pulling row 5
    assert dedup_source.data_next_count == 4
    assert dedup_source.exhausted is False

    dedup_stream.close()
    assert dedup_source.closed is True
    assert dedup_source.data_next_count == 4  # row 5 was never pulled

    # 2. group + aggregate cannot emit before EOF.
    group_source = FakeSource(
        [
            Record({"g": "a"}, origin=Origin("s", 1)),
            Record({"g": "b"}, origin=Origin("s", 2)),
            Record({"g": "a"}, origin=Origin("s", 3)),
        ]
    )
    group_stream = make_group_aggregate_transform(
        GroupStep(by=("g",)),
        AggregateStep(
            aggregations=(AggregationSpec(operation="count", column=None, alias="cnt"),)
        ),
        1,
        2,
    )(group_source.read(), RunContext.create("strict"))
    assert group_source.data_next_count == 0

    first_group = next(group_stream)
    assert group_source.exhausted is True
    assert dict(first_group.data) == {"g": "a", "cnt": 2}
    group_stream.close()
    assert group_source.closed is True


# ---------------------------------------------------------------------------
# L06 (unit/transform side): [18, source skip, "bad", 25, 26, Stop] + limit 2
# ---------------------------------------------------------------------------


def test_b6_l06_unit_source_skip_map_skip_calculate_limit_never_pulls_26() -> None:
    raw_entries: list[str | Exception] = [
        "18",
        DataError("malformed source row", reason="invalid_json", origin=Origin("in.jsonl", 2)),
        "bad",
        "25",
        "26",
    ]
    pulled_indices: list[int] = []
    source_closed = False

    def _local_skip_source(context: RunContext) -> Iterator[Record]:
        nonlocal source_closed
        try:
            for line_no, entry in enumerate(raw_entries, start=1):
                pulled_indices.append(line_no)
                if isinstance(entry, DataError):
                    if context.mode != "skip":
                        raise entry
                    context.report_skip_once(entry)
                    continue
                yield Record({"age": entry}, origin=Origin("in.jsonl", line_no))
        finally:
            source_closed = True

    reporter = SpyReporter()
    root = RunContext.create("skip", reporter=reporter)

    s0 = _local_skip_source(root.child_for_step(0, "input"))
    s1 = make_map_transform(MapStep(column="age", operation="to_int"), 1)(
        s0, root.child_for_step(1, "map")
    )
    s2 = make_calculate_transform(
        CalculateStep(
            column="score",
            expression=parse_expression("age", "steps[1].calculate"),
        ),
        2,
    )(s1, root.child_for_step(2, "calculate"))
    s3 = make_limit_transform(LimitStep(count=2), 3)(
        s2, root.child_for_step(3, "limit")
    )

    out = list(s3)

    assert [dict(r.data) for r in out] == [
        {"age": 18, "score": 18},
        {"age": 25, "score": 25},
    ]
    assert all(type(r.data["age"]) is int and type(r.data["score"]) is int for r in out)
    # Row 5 ("26") must NEVER be pulled after limit 2 is satisfied by row 4 ("25").
    assert pulled_indices == [1, 2, 3, 4]
    assert source_closed is True
    assert reporter.as_tuples() == [
        (0, "input", Origin("in.jsonl", 2), "invalid_json"),
        (1, "map", Origin("in.jsonl", 3), "invalid_conversion"),
    ]
    summary = root.finish_summary(Path("out.json"), written=len(out))
    assert summary.skipped == 2


# ---------------------------------------------------------------------------
# L08 (unit/transform side): Unhandled DataError from next(upstream) never skipped
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name,transform", _all_b_transforms())
def test_b6_l08_unhandled_upstream_data_error_never_converted_to_local_skip(
    name: str,
    transform: RowTransform,
) -> None:
    upstream_err = DataError(
        "unhandled upstream failure",
        reason="upstream_data_error",
        origin=Origin("upstream", 1),
    )
    source = FakeSource([RaiseOnNext(upstream_err)])
    reporter = SpyReporter()
    ctx = RunContext.create("skip", reporter=reporter).child_for_step(1, name)

    with pytest.raises(DataError) as exc_info:
        list(transform(source.read(), ctx))

    assert exc_info.value is upstream_err
    assert reporter.call_count == 0
    assert source.closed is True
