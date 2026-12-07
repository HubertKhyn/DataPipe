"""Unit tests for load_config, SourceFactory, SinkFactory, Execution, and Runner (A3)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
import pytest
import yaml

from datapipe.config import OutputConfig, PipelineConfig, SourceConfig, load_config, parse_config
from datapipe.errors import ConfigError, DataError, OutputError, PlanError, PluginError
from datapipe.execution import Execution, Runner, SinkFactory, SourceFactory
from datapipe.model import Origin, Record
from datapipe.plan import PlanBuilder, PluginDefinition, create_builtin_registry
from datapipe.registry import TransformRegistry
from datapipe.runtime import RunContext, RunSummary, process_records
from datapipe.sinks import CsvSink, JsonSink
from datapipe.sources import CsvSource, JsonlSource
from datapipe.transforms.base import RowTransform


class _OrderSpySource:
    def __init__(
        self,
        log: list[str],
        records: list[Record],
        header: tuple[str, ...] | None = None,
    ) -> None:
        self._log = log
        self._records = list(records)
        self._header = header
        self.header_calls = 0
        self.next_calls = 0
        self.close_calls = 0

    def header(self) -> tuple[str, ...] | None:
        self.header_calls += 1
        self._log.append("source.header")
        return self._header

    def read(self, context: RunContext) -> Iterator[Record]:
        self._log.append("source.read")
        parent = self

        class _Stream(Iterator[Record]):
            def __init__(self) -> None:
                self._idx = 0

            def __iter__(self) -> _Stream:
                return self

            def __next__(self) -> Record:
                parent.next_calls += 1
                parent._log.append(f"source.next:{parent.next_calls}")
                if self._idx >= len(parent._records):
                    raise StopIteration
                rec = parent._records[self._idx]
                self._idx += 1
                return rec

            def close(self) -> None:
                parent.close_calls += 1
                parent._log.append("source.close")

        return _Stream()


class _OrderSpySink:
    def __init__(
        self,
        log: list[str],
        target: Path,
        *,
        fail_with: BaseException | None = None,
    ) -> None:
        self._log = log
        self._target = target
        self._fail_with = fail_with
        self.received_schema: tuple[str, ...] | None = None
        self.received_records: list[Record] = []

    def write_stream(
        self,
        records: Iterator[Record],
        schema: tuple[str, ...] | None,
        context: RunContext,
    ) -> RunSummary:
        self._log.append("sink.write_stream")
        self.received_schema = schema
        if self._fail_with is not None:
            raise self._fail_with
        for record in records:
            self.received_records.append(record)
        return context.finish_summary(self._target, len(self.received_records))


def test_load_config_reads_utf8_yaml_with_safe_load_without_opening_source(
    tmp_path: Path,
) -> None:
    cfg_file = tmp_path / "sub" / "pipeline.yaml"
    cfg_file.parent.mkdir()
    cfg_file.write_text(
        "\n".join(
            [
                "source:",
                "  type: csv",
                "  file: does_not_exist_yet.csv",
                "steps: []",
                "output:",
                "  type: json",
                "  file: out.json",
                "mode: skip",
                "plugins_dir: ../plugins",
            ]
        ),
        encoding="utf-8",
    )

    config = load_config(cfg_file)
    assert config.source == SourceConfig(type="csv", file="does_not_exist_yet.csv")
    assert config.output == OutputConfig(type="json", file="out.json")
    assert config.mode == "skip"
    assert config.plugins_dir == "../plugins"
    assert config.steps == []
    assert config.config_path == cfg_file.resolve(strict=False)


def test_load_config_errors_wrap_io_utf8_yaml_and_unsafe_tags_as_config_error(
    tmp_path: Path,
) -> None:
    with pytest.raises(ConfigError) as missing:
        load_config(tmp_path / "missing.yaml")
    assert isinstance(missing.value.__cause__, OSError)

    bad_utf8 = tmp_path / "bad_utf8.yaml"
    bad_utf8.write_bytes(b"\xff\xfe\x00")
    with pytest.raises(ConfigError) as utf8_err:
        load_config(bad_utf8)
    assert isinstance(utf8_err.value.__cause__, UnicodeDecodeError)

    bad_yaml = tmp_path / "broken.yaml"
    bad_yaml.write_text("source: [\n  unclosed", encoding="utf-8")
    with pytest.raises(ConfigError) as yaml_err:
        load_config(bad_yaml)
    assert isinstance(yaml_err.value.__cause__, yaml.YAMLError)

    unsafe_yaml = tmp_path / "unsafe.yaml"
    unsafe_yaml.write_text(
        "source: !!python/object/apply:os.system ['echo pwned']\n"
        "steps: []\n"
        "output:\n  type: json\n  file: out.json\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError):
        load_config(unsafe_yaml)

    unknown_key = tmp_path / "unknown.yaml"
    unknown_key.write_text(
        "source:\n  type: csv\n  fil: input.csv\n"
        "steps: []\n"
        "output:\n  type: json\n  file: out.json\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match=r"source\.fil"):
        load_config(unknown_key)

    with pytest.raises(TypeError, match="Path"):
        load_config("pipeline.yaml")  # type: ignore[arg-type]


def test_source_and_sink_factories_resolve_relative_to_config_parent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_dir = tmp_path / "project" / "configs"
    cfg_dir.mkdir(parents=True)
    cfg_path = cfg_dir / "pipeline.yaml"
    other_cwd = tmp_path / "elsewhere"
    other_cwd.mkdir()
    monkeypatch.chdir(other_cwd)

    csv_src = SourceFactory.create(SourceConfig("csv", "../data/in.csv"), cfg_path)
    jsonl_src = SourceFactory.create(
        SourceConfig("jsonl", "in.jsonl"), cfg_path
    )
    csv_sink = SinkFactory.create(OutputConfig("csv", "../out/res.csv"), cfg_path)
    json_sink = SinkFactory.create(OutputConfig("json", "res.json"), cfg_path)

    assert isinstance(csv_src, CsvSource)
    assert csv_src.path == (tmp_path / "project" / "data" / "in.csv").resolve(strict=False)
    assert isinstance(jsonl_src, JsonlSource)
    assert jsonl_src.path == (cfg_dir / "in.jsonl").resolve(strict=False)
    assert isinstance(csv_sink, CsvSink)
    assert csv_sink.target == (tmp_path / "project" / "out" / "res.csv").resolve(strict=False)
    assert isinstance(json_sink, JsonSink)
    assert json_sink.target == (cfg_dir / "res.json").resolve(strict=False)


def test_execution_schema_lazy_records_and_idempotent_reverse_close() -> None:
    log: list[str] = []
    source = _OrderSpySource(
        log,
        [
            Record({"a": "1", "b": "2"}, Origin("in.csv", 2)),
            Record({"a": "3", "b": "4"}, Origin("in.csv", 3)),
        ],
        header=("a", "b"),
    )
    registry = create_builtin_registry()
    select_plan = PlanBuilder().build([{"select": {"columns": ["b"]}}], registry)
    exec_select = Execution(source, select_plan)

    # Static select schema must NOT touch source.header().
    assert exec_select.output_schema() == ("b",)
    assert source.header_calls == 0

    ctx = RunContext.create("strict")
    stream = exec_select.records(ctx)
    assert source.next_calls == 0

    first = next(stream)
    assert first == Record({"b": "2"}, Origin("in.csv", 2))
    assert source.next_calls == 1

    exec_select.close()
    assert source.close_calls == 1
    exec_select.close()
    assert source.close_calls == 1

    with pytest.raises(RuntimeError, match="closed"):
        exec_select.records(ctx)


def test_runner_enforces_order_static_validation_and_same_path_rejection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path = tmp_path / "pipeline.yaml"

    # 1. Invalid plan fails BEFORE source or sink factories are invoked.
    factory_called = False

    def _boom_source(*args: object, **kwargs: object) -> object:
        nonlocal factory_called
        factory_called = True
        raise AssertionError("SourceFactory must not run before PlanBuilder")

    monkeypatch.setattr(SourceFactory, "create", staticmethod(_boom_source))
    bad_plan_cfg = parse_config(
        {
            "source": {"type": "csv", "file": "in.csv"},
            "steps": [{"nonexistent_step": {}}],
            "output": {"type": "json", "file": "out.json"},
        },
        cfg_path,
    )
    with pytest.raises(PlanError):
        Runner.execute(bad_plan_cfg)
    assert factory_called is False

    # 2. Same resolved source and output path rejected BEFORE source/sink creation.
    same_path_cfg = parse_config(
        {
            "source": {"type": "csv", "file": "data.csv"},
            "steps": [],
            "output": {"type": "csv", "file": "./sub/../data.csv"},
        },
        cfg_path,
    )
    with pytest.raises(ConfigError, match="same file"):
        Runner.execute(same_path_cfg)
    assert factory_called is False


def test_runner_executes_plugins_plan_schema_pull_close_in_order(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log: list[str] = []
    cfg_path = tmp_path / "pipeline.yaml"
    source = _OrderSpySource(
        log,
        [Record({"name": "  Ada  "}, Origin("in.csv", 2))],
        header=("name",),
    )
    sink = _OrderSpySink(log, tmp_path / "out.json")

    def _fake_load_plugins(
        base_registry: TransformRegistry,
        plugins_dir: Path,
    ) -> TransformRegistry:
        log.append(f"plugins:{plugins_dir.name}")
        staged = base_registry.clone_for_run()

        def _validate(raw: object, path: str) -> PluginDefinition:
            def _factory(defn: PluginDefinition, step_index: int) -> RowTransform:
                def _transform(
                    upstream: Iterator[Record],
                    context: RunContext,
                ) -> Iterator[Record]:
                    return process_records(
                        upstream,
                        context,
                        lambda rec: rec.with_data(
                            {"name": str(rec.data["name"]).strip()}
                        ),
                    )

                return _transform

            return PluginDefinition(name="trim_name", params={}, factory=_factory)

        staged.register("trim_name", _validate, is_builtin=False)
        return staged

    monkeypatch.setattr("datapipe.execution._load_plugins", _fake_load_plugins)
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda c, p: source))
    monkeypatch.setattr(SinkFactory, "create", staticmethod(lambda c, p: sink))

    base_registry = create_builtin_registry()
    config = parse_config(
        {
            "source": {"type": "csv", "file": "in.csv"},
            "plugins_dir": "custom_plugins",
            "steps": [{"trim_name": {}}],
            "output": {"type": "json", "file": "out.json"},
        },
        cfg_path,
    )

    summary = Runner.execute(config, registry=base_registry)

    assert "trim_name" not in base_registry
    assert summary.written == 1
    assert summary.skipped == 0
    assert sink.received_schema is None
    assert sink.received_records == [Record({"name": "Ada"}, Origin("in.csv", 2))]
    assert log[0] == "plugins:custom_plugins"
    assert log.index("source.header") < log.index("source.read")
    assert log.index("source.read") < log.index("sink.write_stream")
    assert log[-1] == "source.close"


def test_runner_closes_execution_on_sink_failure_and_skips_plugin_loader_when_unset(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log: list[str] = []
    source = _OrderSpySource(log, [Record({"a": "1"}, Origin("in.csv", 2))], header=("a",))
    sink = _OrderSpySink(log, tmp_path / "out.json", fail_with=OutputError("disk full"))

    def _forbidden_plugins(*args: object, **kwargs: object) -> TransformRegistry:
        raise AssertionError("_load_plugins must not be called without plugins_dir")

    monkeypatch.setattr("datapipe.execution._load_plugins", _forbidden_plugins)
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda c, p: source))
    monkeypatch.setattr(SinkFactory, "create", staticmethod(lambda c, p: sink))

    config = parse_config(
        {
            "source": {"type": "csv", "file": "in.csv"},
            "steps": [],
            "output": {"type": "json", "file": "out.json"},
        },
        tmp_path / "pipeline.yaml",
    )

    with pytest.raises(OutputError, match="disk full"):
        Runner.execute(config)

    assert source.close_calls == 1


def test_runner_fuses_group_and_aggregate_with_aggregate_step_index(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    log: list[str] = []
    source = _OrderSpySource(
        log,
        [
            Record({"product": "A", "total": 100}, Origin("s.csv", 2)),
            Record({"product": "A", "total": 200}, Origin("s.csv", 3)),
            Record({"product": "B", "total": 50}, Origin("s.csv", 4)),
        ],
        header=("product", "total"),
    )
    sink = _OrderSpySink(log, tmp_path / "out.json")
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda c, p: source))
    monkeypatch.setattr(SinkFactory, "create", staticmethod(lambda c, p: sink))

    config = parse_config(
        {
            "source": {"type": "csv", "file": "s.csv"},
            "steps": [
                {"group": {"by": "product"}},
                {"aggregate": {"column": "total", "operation": "sum", "as": "total"}},
            ],
            "output": {"type": "json", "file": "out.json"},
        },
        tmp_path / "pipeline.yaml",
    )

    summary = Runner.execute(config)

    assert summary.written == 2
    assert sink.received_schema == ("product", "total")
    assert sink.received_records == [
        Record({"product": "A", "total": 300}, Origin("step:2:aggregate", 1)),
        Record({"product": "B", "total": 50}, Origin("step:2:aggregate", 2)),
    ]


def test_runner_raises_plugin_error_when_plugins_dir_configured_without_discovery(
    tmp_path: Path,
) -> None:
    config = parse_config(
        {
            "source": {"type": "csv", "file": "in.csv"},
            "plugins_dir": "plugins",
            "steps": [],
            "output": {"type": "json", "file": "out.json"},
        },
        tmp_path / "pipeline.yaml",
    )
    with pytest.raises(PluginError):
        Runner.execute(config)
