"""Unit tests for pure root configuration parsing (datapipe.config.parse_config)."""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from pathlib import Path
import pytest

from datapipe.config import (
    OutputConfig,
    PipelineConfig,
    SourceConfig,
    parse_config,
)
from datapipe.errors import ConfigError


def _valid_raw() -> dict[str, object]:
    return {
        "source": {"type": "csv", "file": "sales.csv"},
        "steps": [],
        "output": {"type": "json", "file": "result.json"},
    }


def test_parse_config_minimal_defaults_and_normalizes_config_path() -> None:
    relative_cfg = Path("nonexistent_dir/../configs/pipeline.yaml")
    config = parse_config(_valid_raw(), relative_cfg)

    assert config == PipelineConfig(
        source=SourceConfig(type="csv", file="sales.csv"),
        output=OutputConfig(type="json", file="result.json"),
        steps=[],
        plugins_dir=None,
        mode="strict",
        config_path=relative_cfg.resolve(strict=False),
    )
    assert config.config_path.is_absolute()
    assert config.source.file == "sales.csv"
    assert config.output.file == "result.json"

    with pytest.raises(FrozenInstanceError):
        config.mode = "skip"  # type: ignore[misc]


def test_parse_config_accepts_full_options_and_keeps_steps_unparsed() -> None:
    sentinel_steps = {"not_validated_in_A1": [1, 2, 3]}
    raw = {
        "source": {"type": "jsonl", "file": "data/people.jsonl"},
        "output": {"type": "csv", "file": "out/result.csv"},
        "mode": "skip",
        "plugins_dir": "../common/plugins",
        "steps": sentinel_steps,
    }
    config = parse_config(raw, Path("examples/people/pipeline.yaml"))

    assert config.source == SourceConfig(type="jsonl", file="data/people.jsonl")
    assert config.output == OutputConfig(type="csv", file="out/result.csv")
    assert config.mode == "skip"
    assert config.plugins_dir == "../common/plugins"
    assert config.steps is sentinel_steps


def test_parse_config_accepts_explicit_null_plugins_dir() -> None:
    raw = _valid_raw()
    raw["plugins_dir"] = None
    config = parse_config(raw, Path("pipeline.yaml"))
    assert config.plugins_dir is None


@pytest.mark.parametrize("bad_root", [None, [], "text", 123, True, False])
def test_parse_config_rejects_non_mapping_root(bad_root: object) -> None:
    with pytest.raises(ConfigError, match="mapping"):
        parse_config(bad_root, Path("pipeline.yaml"))


def test_parse_config_rejects_non_string_root_key() -> None:
    raw: dict[object, object] = {
        1: "bad",
        "source": {"type": "csv", "file": "a.csv"},
        "steps": [],
        "output": {"type": "json", "file": "b.json"},
    }
    with pytest.raises(ConfigError, match="strings"):
        parse_config(raw, Path("pipeline.yaml"))


@pytest.mark.parametrize("missing_key", ["source", "steps", "output"])
def test_parse_config_requires_mandatory_root_keys(missing_key: str) -> None:
    raw = _valid_raw()
    del raw[missing_key]

    with pytest.raises(ConfigError, match=missing_key):
        parse_config(raw, Path("pipeline.yaml"))


def test_parse_config_reports_exact_path_for_unknown_keys() -> None:
    raw_root = _valid_raw()
    raw_root["unknown_root"] = 1
    with pytest.raises(ConfigError, match="unknown_root"):
        parse_config(raw_root, Path("pipeline.yaml"))

    raw_src = _valid_raw()
    raw_src["source"] = {"type": "csv", "file": "a.csv", "fil": "typo.csv"}
    with pytest.raises(ConfigError, match=r"source\.fil"):
        parse_config(raw_src, Path("pipeline.yaml"))

    raw_out = _valid_raw()
    raw_out["output"] = {"type": "json", "file": "b.json", "encoding": "utf-8"}
    with pytest.raises(ConfigError, match=r"output\.encoding"):
        parse_config(raw_out, Path("pipeline.yaml"))


@pytest.mark.parametrize(
    ("section", "payload", "expected_path"),
    [
        ("source", None, "source"),
        ("source", [], "source"),
        ("source", {"file": "a.csv"}, r"source\.type"),
        ("source", {"type": "csv"}, r"source\.file"),
        ("source", {"type": "json", "file": "a.json"}, r"source\.type"),
        ("source", {"type": "CSV", "file": "a.csv"}, r"source\.type"),
        ("source", {"type": True, "file": "a.csv"}, r"source\.type"),
        ("source", {"type": "csv", "file": ""}, r"source\.file"),
        ("source", {"type": "csv", "file": "   "}, r"source\.file"),
        ("source", {"type": "csv", "file": True}, r"source\.file"),
        ("source", {"type": "csv", "file": 123}, r"source\.file"),
        ("output", None, "output"),
        ("output", "result.json", "output"),
        ("output", {"file": "out.json"}, r"output\.type"),
        ("output", {"type": "json"}, r"output\.file"),
        ("output", {"type": "jsonl", "file": "out.jsonl"}, r"output\.type"),
        ("output", {"type": "JSON", "file": "out.json"}, r"output\.type"),
        ("output", {"type": False, "file": "out.json"}, r"output\.type"),
        ("output", {"type": "csv", "file": ""}, r"output\.file"),
        ("output", {"type": "csv", "file": "\t"}, r"output\.file"),
        ("output", {"type": "csv", "file": False}, r"output\.file"),
    ],
)
def test_parse_config_rejects_invalid_source_and_output(
    section: str,
    payload: object,
    expected_path: str,
) -> None:
    raw = _valid_raw()
    raw[section] = payload

    with pytest.raises(ConfigError, match=expected_path):
        parse_config(raw, Path("pipeline.yaml"))


@pytest.mark.parametrize(
    "bad_mode",
    [None, True, False, 0, "STRICT", "ignore", ""],
)
def test_parse_config_rejects_invalid_mode(bad_mode: object) -> None:
    raw = _valid_raw()
    raw["mode"] = bad_mode

    with pytest.raises(ConfigError, match="mode"):
        parse_config(raw, Path("pipeline.yaml"))


@pytest.mark.parametrize(
    "bad_plugins_dir",
    ["", "   ", True, False, 42, ["plugins"]],
)
def test_parse_config_rejects_invalid_plugins_dir(
    bad_plugins_dir: object,
) -> None:
    raw = _valid_raw()
    raw["plugins_dir"] = bad_plugins_dir

    with pytest.raises(ConfigError, match="plugins_dir"):
        parse_config(raw, Path("pipeline.yaml"))


def test_parse_config_requires_path_instance() -> None:
    with pytest.raises(TypeError, match="Path"):
        parse_config(_valid_raw(), "pipeline.yaml")  # type: ignore[arg-type]
