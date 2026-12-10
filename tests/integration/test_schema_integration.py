"""Integration tests for B5 schema derivation and step combinations on real Runner (T13, A08, A03)."""

from __future__ import annotations

from collections.abc import Iterator
import json
from pathlib import Path
import pytest
import yaml

from datapipe.config import load_config
from datapipe.errors import OutputError, PlanError
from datapipe.execution import Runner, SourceFactory
from datapipe.model import Record
from datapipe.runtime import RunContext
from datapipe.sinks.atomic import TEMP_SUFFIX
from datapipe.sources import CsvSource, JsonlSource
from tests.harness import (
    assert_json_data_equal,
    read_csv_rows,
)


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


def _write_plugins(plugins_dir: Path) -> None:
    plugins_dir.mkdir(parents=True, exist_ok=True)
    (plugins_dir / "people_tools.py").write_text(
        "\n".join(
            [
                "from datapipe.errors import DataError",
                "from datapipe.model import Record",
                "from datapipe.plugins import register",
                "",
                "@register('normalize_email')",
                "def normalize_email(record: Record, *, column: str) -> Record:",
                "    if column not in record.data:",
                "        raise DataError(f'Missing {column}', reason='missing_column', origin=record.origin)",
                "    val = record.data[column]",
                "    if not isinstance(val, str):",
                "        raise DataError('Expected str', reason='invalid_type', origin=record.origin)",
                "    updated = dict(record.data)",
                "    updated[column] = val.strip().lower()",
                "    return record.with_data(updated)",
                "",
                "@register('add_tag')",
                "def add_tag(record: Record, *, tag: str) -> Record:",
                "    updated = dict(record.data)",
                "    updated['tag'] = tag",
                "    return record.with_data(updated)",
                "",
            ]
        ),
        encoding="utf-8",
    )


class _CountingCsvSource(CsvSource):
    """Real CsvSource spying on header() and data row pulls."""

    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.header_calls = 0
        self.data_next_count = 0
        self.close_count = 0

    def header(self) -> tuple[str, ...] | None:
        self.header_calls += 1
        return super().header()

    def read(self, context: RunContext) -> Iterator[Record]:
        inner = super().read(context)
        try:
            for record in inner:
                self.data_next_count += 1
                yield record
        finally:
            self.close_count += 1
            inner.close()  # type: ignore[attr-defined]


class _CountingJsonlSource(JsonlSource):
    """Real JsonlSource spying on header() and data row pulls."""

    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.header_calls = 0
        self.data_next_count = 0
        self.close_count = 0

    def header(self) -> tuple[str, ...] | None:
        self.header_calls += 1
        return super().header()

    def read(self, context: RunContext) -> Iterator[Record]:
        inner = super().read(context)
        try:
            for record in inner:
                self.data_next_count += 1
                yield record
        finally:
            self.close_count += 1
            inner.close()  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# 1. group -> aggregate -> sort -> select -> limit (T13)
# ---------------------------------------------------------------------------


def test_b5_t13_group_aggregate_sort_select_limit_preserves_order_and_types(
    tmp_path: Path,
) -> None:
    src = tmp_path / "orders.csv"
    src.write_text(
        "\n".join(
            [
                "dept,amount",
                "eng,100",
                "hr,500",
                "eng,250",
                "ops,200",
                "ops,50",
                "sales,900",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    steps: list[object] = [
        {"map": {"column": "amount", "operation": "to_int"}},
        {"group": {"by": "dept"}},
        {
            "aggregate": {
                "operations": [
                    {"operation": "count", "as": "n"},
                    {"column": "amount", "operation": "sum", "as": "total"},
                    {"column": "amount", "operation": "average", "as": "avg"},
                ]
            }
        },
        {"sort": {"by": ["total"], "direction": "desc"}},
        {"select": {"columns": ["total", "dept", "avg"]}},
        {"limit": {"count": 2}},
    ]

    # JSON output preserves exact native int/float types and key order.
    json_cfg = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "orders.csv"},
        output={"type": "json", "file": "top2.json"},
        steps=steps,
        filename="pipeline_json.yaml",
    )
    summary_json = Runner.execute(load_config(json_cfg))
    assert summary_json.written == 2
    assert summary_json.skipped == 0
    actual_json = json.loads((tmp_path / "top2.json").read_text(encoding="utf-8"))
    assert_json_data_equal(
        actual_json,
        [
            {"total": 900, "dept": "sales", "avg": 900.0},
            {"total": 500, "dept": "hr", "avg": 500.0},
        ],
    )

    # CSV output uses the exact select column order, never the source or aggregate order.
    csv_cfg = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "orders.csv"},
        output={"type": "csv", "file": "top2.csv"},
        steps=steps,
        filename="pipeline_csv.yaml",
    )
    summary_csv = Runner.execute(load_config(csv_cfg))
    assert summary_csv.written == 2
    assert summary_csv.skipped == 0
    assert read_csv_rows(tmp_path / "top2.csv") == [
        ["total", "dept", "avg"],
        ["900", "sales", "900.0"],
        ["500", "hr", "500.0"],
    ]


# ---------------------------------------------------------------------------
# 2. rename -> map -> calculate -> select updates schema; never stale CSV header
# ---------------------------------------------------------------------------


def test_b5_t13_rename_map_calculate_select_updates_csv_header_not_stale(
    tmp_path: Path,
) -> None:
    src = tmp_path / "items.csv"
    src.write_text(
        "\n".join(
            [
                "item,price,qty",
                "apple,10,3",
                "pear,25,2",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    # Without final select: CSV header must reflect rename (in place) + calculate (appended).
    cfg_derived = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "items.csv"},
        output={"type": "csv", "file": "derived.csv"},
        steps=[
            {"rename": {"column": "price", "to": "unit_price"}},
            {"map": {"column": "unit_price", "operation": "to_int"}},
            {"map": {"column": "qty", "operation": "to_int"}},
            {"calculate": {"column": "total", "expression": "unit_price * qty"}},
        ],
        filename="derived.yaml",
    )
    summary = Runner.execute(load_config(cfg_derived))
    assert summary.written == 2
    assert read_csv_rows(tmp_path / "derived.csv") == [
        ["item", "unit_price", "qty", "total"],
        ["apple", "10", "3", "30"],
        ["pear", "25", "2", "50"],
    ]

    # Same pipeline on header-only CSV (0 data rows): still writes updated header, never stale.
    empty_src = tmp_path / "empty_items.csv"
    empty_src.write_text("item,price,qty\n", encoding="utf-8")
    cfg_empty_derived = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "empty_items.csv"},
        output={"type": "csv", "file": "empty_derived.csv"},
        steps=[
            {"rename": {"column": "price", "to": "unit_price"}},
            {"map": {"column": "unit_price", "operation": "to_int"}},
            {"map": {"column": "qty", "operation": "to_int"}},
            {"calculate": {"column": "total", "expression": "unit_price * qty"}},
        ],
        filename="empty_derived.yaml",
    )
    summary_empty = Runner.execute(load_config(cfg_empty_derived))
    assert summary_empty.written == 0
    assert read_csv_rows(tmp_path / "empty_derived.csv") == [
        ["item", "unit_price", "qty", "total"]
    ]

    # With final select: CSV header matches exact select order.
    cfg_selected = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "items.csv"},
        output={"type": "csv", "file": "selected.csv"},
        steps=[
            {"rename": {"column": "price", "to": "unit_price"}},
            {"map": {"column": "unit_price", "operation": "to_int"}},
            {"map": {"column": "qty", "operation": "to_int"}},
            {"calculate": {"column": "total", "expression": "unit_price * qty"}},
            {"select": {"columns": ["total", "item"]}},
        ],
        filename="selected.yaml",
    )
    Runner.execute(load_config(cfg_selected))
    assert read_csv_rows(tmp_path / "selected.csv") == [
        ["total", "item"],
        ["30", "apple"],
        ["50", "pear"],
    ]


def test_b5_t13_static_schema_collisions_against_csv_header_fail_before_data_next(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src = tmp_path / "items.csv"
    src.write_text("item,price,qty\napple,10,3\n", encoding="utf-8")

    # 1. rename colliding with existing CSV column -> PlanError before data next
    spy_rename = _CountingCsvSource(src)
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda _c, _p: spy_rename))
    cfg_rename_collision = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "items.csv"},
        output={"type": "csv", "file": "out1.csv"},
        steps=[{"rename": {"column": "price", "to": "qty"}}],
        mode="skip",
        filename="rename_collision.yaml",
    )
    with pytest.raises(PlanError):
        Runner.execute(load_config(cfg_rename_collision))
    assert spy_rename.header_calls == 1
    assert spy_rename.data_next_count == 0
    assert not (tmp_path / "out1.csv").exists()

    # 2. calculate target colliding with existing CSV column -> PlanError before data next
    spy_calc = _CountingCsvSource(src)
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda _c, _p: spy_calc))
    cfg_calc_collision = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "items.csv"},
        output={"type": "csv", "file": "out2.csv"},
        steps=[
            {"map": {"column": "price", "operation": "to_int"}},
            {"calculate": {"column": "qty", "expression": "price * 2"}},
        ],
        mode="skip",
        filename="calc_collision.yaml",
    )
    with pytest.raises(PlanError):
        Runner.execute(load_config(cfg_calc_collision))
    assert spy_calc.header_calls == 1
    assert spy_calc.data_next_count == 0
    assert not (tmp_path / "out2.csv").exists()


# ---------------------------------------------------------------------------
# 3. limit: 0 on empty and non-empty input does not pull data; known schema -> CSV header
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "csv_content",
    [
        pytest.param("name,price\n", id="empty-csv"),
        pytest.param("name,price\nwidget,42\ngadget,99\n", id="non-empty-csv"),
    ],
)
def test_b5_t13_limit_zero_csv_writes_derived_header_without_reading_data(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    csv_content: str,
) -> None:
    src = tmp_path / "in.csv"
    src.write_text(csv_content, encoding="utf-8")
    spy = _CountingCsvSource(src)
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda _c, _p: spy))

    cfg = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "in.csv"},
        output={"type": "csv", "file": "out.csv"},
        steps=[
            {"rename": {"column": "price", "to": "cost"}},
            {"calculate": {"column": "double_cost", "expression": "cost * 2"}},
            {"limit": {"count": 0}},
        ],
    )
    summary = Runner.execute(load_config(cfg))

    assert summary.written == 0
    assert summary.skipped == 0
    assert spy.data_next_count == 0
    assert read_csv_rows(tmp_path / "out.csv") == [["name", "cost", "double_cost"]]


def test_b5_t13_limit_zero_jsonl_with_static_select_writes_header_without_reading_data(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src = tmp_path / "in.jsonl"
    src.write_text('{"name": "Ada", "age": 30}\n', encoding="utf-8")
    spy = _CountingJsonlSource(src)
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda _c, _p: spy))

    cfg = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "in.jsonl"},
        output={"type": "csv", "file": "out.csv"},
        steps=[
            {"select": {"columns": ["name", "age"]}},
            {"limit": {"count": 0}},
        ],
    )
    summary = Runner.execute(load_config(cfg))

    assert summary.written == 0
    assert spy.header_calls == 0
    assert spy.data_next_count == 0
    assert read_csv_rows(tmp_path / "out.csv") == [["name", "age"]]


def test_b5_t13_limit_zero_after_group_aggregate_writes_static_header_without_pulling(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src = tmp_path / "in.jsonl"
    src.write_text('{"dept": "eng", "salary": 100}\n', encoding="utf-8")
    spy = _CountingJsonlSource(src)
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda _c, _p: spy))

    cfg = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "in.jsonl"},
        output={"type": "csv", "file": "agg_limit0.csv"},
        steps=[
            {"group": {"by": "dept"}},
            {"aggregate": {"column": "salary", "operation": "sum", "as": "total"}},
            {"limit": {"count": 0}},
        ],
    )
    summary = Runner.execute(load_config(cfg))

    assert summary.written == 0
    assert spy.header_calls == 0
    assert spy.data_next_count == 0
    assert read_csv_rows(tmp_path / "agg_limit0.csv") == [["dept", "total"]]


# ---------------------------------------------------------------------------
# 4. Plugin invalidates schema to None; subsequent select restores it; A08 empty JSONL -> CSV
# ---------------------------------------------------------------------------


def test_b5_t13_a03_plugin_invalidates_schema_and_select_restores_people_columns(
    tmp_path: Path,
) -> None:
    plugins_dir = tmp_path / "plugins"
    _write_plugins(plugins_dir)

    # Non-empty JSONL -> filter -> normalize_email -> select([name, email]) -> CSV
    src = tmp_path / "people.jsonl"
    src.write_text(
        "\n".join(
            [
                '{"name": "Petr", "age": 17, "email": " PETR@EXAMPLE.COM "}',
                '{"name": "John Doe", "age": 25, "email": "  John.Doe@Example.COM "}',
                '{"name": "Jana Svobodova", "age": 31, "email": "JANA.SVOBODOVA@EXAMPLE.COM"}',
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    cfg = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "people.jsonl"},
        output={"type": "csv", "file": "people.csv"},
        plugins_dir="plugins",
        steps=[
            {"filter": {"column": "age", "operator": "ge", "value": 18}},
            {"normalize_email": {"column": "email"}},
            {"select": {"columns": ["name", "email"]}},
        ],
        filename="people.yaml",
    )
    summary = Runner.execute(load_config(cfg))
    assert summary.written == 2
    assert read_csv_rows(tmp_path / "people.csv") == [
        ["name", "email"],
        ["John Doe", "john.doe@example.com"],
        ["Jana Svobodova", "jana.svobodova@example.com"],
    ]

    # Empty stream after plugin + select: select restores known schema -> valid header-only CSV
    cfg_empty = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "people.jsonl"},
        output={"type": "csv", "file": "people_empty.csv"},
        plugins_dir="plugins",
        steps=[
            {"filter": {"column": "age", "operator": "gt", "value": 100}},
            {"normalize_email": {"column": "email"}},
            {"select": {"columns": ["name", "email"]}},
        ],
        filename="people_empty.yaml",
    )
    summary_empty = Runner.execute(load_config(cfg_empty))
    assert summary_empty.written == 0
    assert read_csv_rows(tmp_path / "people_empty.csv") == [["name", "email"]]


def test_b5_t13_plugin_never_reuses_stale_csv_header_after_invalidation(
    tmp_path: Path,
) -> None:
    plugins_dir = tmp_path / "plugins"
    _write_plugins(plugins_dir)

    src = tmp_path / "in.csv"
    src.write_text("id,name\n1,Alice\n", encoding="utf-8")

    # 1. Non-empty CSV -> add_tag plugin -> CSV: dynamic header includes added 'tag' column.
    cfg_non_empty = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "in.csv"},
        output={"type": "csv", "file": "tagged.csv"},
        plugins_dir="plugins",
        steps=[{"add_tag": {"tag": "vip"}}],
        filename="tagged.yaml",
    )
    summary = Runner.execute(load_config(cfg_non_empty))
    assert summary.written == 1
    assert read_csv_rows(tmp_path / "tagged.csv") == [
        ["id", "name", "tag"],
        ["1", "Alice", "vip"],
    ]

    # 2. Empty CSV (0 data rows) -> add_tag plugin -> CSV: schema was invalidated to None,
    # so it MUST NOT silently fall back to the pre-plugin CSV header ['id', 'name'].
    empty_csv = tmp_path / "empty.csv"
    empty_csv.write_text("id,name\n", encoding="utf-8")
    out_invalidated = tmp_path / "tagged_empty.csv"
    cfg_empty_plugin = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "empty.csv"},
        output={"type": "csv", "file": "tagged_empty.csv"},
        plugins_dir="plugins",
        steps=[{"add_tag": {"tag": "vip"}}],
        filename="tagged_empty.yaml",
    )
    with pytest.raises(OutputError):
        Runner.execute(load_config(cfg_empty_plugin))
    assert not out_invalidated.exists()
    assert list(tmp_path.glob(f"*{TEMP_SUFFIX}")) == []

    # 3. Empty CSV -> plugin -> rename still has unknown schema -> OutputError (never stale header)
    out_plugin_rename = tmp_path / "tagged_renamed_empty.csv"
    cfg_plugin_rename = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "empty.csv"},
        output={"type": "csv", "file": "tagged_renamed_empty.csv"},
        plugins_dir="plugins",
        steps=[
            {"add_tag": {"tag": "vip"}},
            {"rename": {"column": "name", "to": "full_name"}},
        ],
        filename="tagged_rename_empty.yaml",
    )
    with pytest.raises(OutputError):
        Runner.execute(load_config(cfg_plugin_rename))
    assert not out_plugin_rename.exists()

    # 4. Empty CSV -> plugin -> group + aggregate restores known static schema -> header-only CSV
    cfg_plugin_agg = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "empty.csv"},
        output={"type": "csv", "file": "tagged_agg_empty.csv"},
        plugins_dir="plugins",
        steps=[
            {"add_tag": {"tag": "vip"}},
            {"group": {"by": "tag"}},
            {"aggregate": {"operation": "count", "as": "cnt"}},
        ],
        filename="tagged_agg_empty.yaml",
    )
    summary_plugin_agg = Runner.execute(load_config(cfg_plugin_agg))
    assert summary_plugin_agg.written == 0
    assert read_csv_rows(tmp_path / "tagged_agg_empty.csv") == [["tag", "cnt"]]


@pytest.mark.parametrize(
    ("jsonl_content", "steps"),
    [
        pytest.param("", [], id="empty-jsonl-no-steps"),
        pytest.param(
            '{"name": "Ada", "age": 20}\n',
            [{"filter": {"column": "age", "operator": "gt", "value": 99}}],
            id="jsonl-all-filtered-out",
        ),
    ],
)
def test_b5_a08_empty_dynamic_jsonl_to_csv_raises_output_error_without_target(
    tmp_path: Path,
    jsonl_content: str,
    steps: list[object],
) -> None:
    src = tmp_path / "in.jsonl"
    src.write_text(jsonl_content, encoding="utf-8")
    target = tmp_path / "out.csv"

    cfg = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "in.jsonl"},
        output={"type": "csv", "file": "out.csv"},
        steps=steps,
    )
    with pytest.raises(OutputError):
        Runner.execute(load_config(cfg))

    assert not target.exists()
    assert list(tmp_path.glob(f"*{TEMP_SUFFIX}")) == []


# ---------------------------------------------------------------------------
# 5. Empty aggregation has static schema (group keys + aliases) and 0 rows
# ---------------------------------------------------------------------------


def test_b5_t13_a08_empty_aggregation_writes_static_csv_header_and_empty_json(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src = tmp_path / "empty.jsonl"
    src.write_text("", encoding="utf-8")

    steps: list[object] = [
        {"group": {"by": ["region", "dept"]}},
        {
            "aggregate": {
                "operations": [
                    {"operation": "count"},
                    {"column": "amount", "operation": "sum", "as": "total_amount"},
                ]
            }
        },
    ]

    # Empty JSONL -> group+aggregate -> CSV succeeds (static schema known!) with header only.
    spy_csv = _CountingJsonlSource(src)
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda _c, _p: spy_csv))
    cfg_csv = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "empty.jsonl"},
        output={"type": "csv", "file": "agg_empty.csv"},
        steps=steps,
        filename="agg_csv.yaml",
    )
    summary_csv = Runner.execute(load_config(cfg_csv))
    assert summary_csv.written == 0
    assert summary_csv.skipped == 0
    assert spy_csv.header_calls == 0
    assert read_csv_rows(tmp_path / "agg_empty.csv") == [
        ["region", "dept", "count", "total_amount"]
    ]

    # Empty JSONL -> group+aggregate -> JSON writes [].
    spy_json = _CountingJsonlSource(src)
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda _c, _p: spy_json))
    cfg_json = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "empty.jsonl"},
        output={"type": "json", "file": "agg_empty.json"},
        steps=steps,
        filename="agg_json.yaml",
    )
    summary_json = Runner.execute(load_config(cfg_json))
    assert summary_json.written == 0
    assert (tmp_path / "agg_empty.json").read_text(encoding="utf-8").strip() == "[]"


# ---------------------------------------------------------------------------
# 6. Post-aggregation ROWS continuation & forbidden GROUPED -> plugin before data
# ---------------------------------------------------------------------------


def test_b5_t13_post_aggregation_continues_with_rows_steps_including_plugin_and_regroup(
    tmp_path: Path,
) -> None:
    plugins_dir = tmp_path / "plugins"
    _write_plugins(plugins_dir)

    src = tmp_path / "sales.jsonl"
    src.write_text(
        "\n".join(
            [
                '{"region": "EU", "product": "A", "amount": 100}',
                '{"region": "EU", "product": "A", "amount": 50}',
                '{"region": "EU", "product": "B", "amount": 200}',
                '{"region": "US", "product": "C", "amount": 40}',
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    cfg = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": "sales.jsonl"},
        output={"type": "csv", "file": "post_agg.csv"},
        plugins_dir="plugins",
        steps=[
            {"group": {"by": ["region", "product"]}},
            {"aggregate": {"column": "amount", "operation": "sum", "as": "prod_total"}},
            {"filter": {"column": "prod_total", "operator": "ge", "value": 100}},
            {"calculate": {"column": "with_tax", "expression": "prod_total * 2"}},
            {"rename": {"column": "with_tax", "to": "gross"}},
            {"add_tag": {"tag": "ok"}},
            {"group": {"by": ["region", "tag"]}},
            {"aggregate": {"column": "gross", "operation": "sum", "as": "region_gross"}},
        ],
    )
    summary = Runner.execute(load_config(cfg))
    assert summary.written == 1
    assert read_csv_rows(tmp_path / "post_agg.csv") == [
        ["region", "tag", "region_gross"],
        ["EU", "ok", "700"],
    ]


def test_b5_t13_grouped_to_plugin_fails_before_opening_data_even_in_skip_mode(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugins_dir = tmp_path / "plugins"
    _write_plugins(plugins_dir)

    source_called = False

    def _forbid_source(*_args: object, **_kwargs: object) -> object:
        nonlocal source_called
        source_called = True
        raise AssertionError("SourceFactory must not be invoked on invalid GROUPED -> plugin")

    monkeypatch.setattr(SourceFactory, "create", staticmethod(_forbid_source))

    cfg = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "does_not_exist.csv"},
        output={"type": "csv", "file": "out.csv"},
        plugins_dir="plugins",
        mode="skip",
        steps=[
            {"group": {"by": "dept"}},
            {"add_tag": {"tag": "bad"}},
            {"aggregate": {"operation": "count"}},
        ],
    )
    with pytest.raises(PlanError):
        Runner.execute(load_config(cfg))

    assert source_called is False
    assert not (tmp_path / "out.csv").exists()
