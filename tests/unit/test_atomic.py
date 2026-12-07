"""Unit and fault-injection tests for the atomic output writer (D1, E12)."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from datapipe.errors import DataError, OutputError
from datapipe.sinks import atomic_write
from datapipe.sinks.atomic import TEMP_SUFFIX


def _temp_files(directory: Path) -> list[Path]:
    """Return leftover temporary files of the atomic writer in ``directory``."""
    return [p for p in directory.iterdir() if p.name.endswith(TEMP_SUFFIX)]


# --- success --------------------------------------------------------------


def test_creates_new_target_and_leaves_no_temp_file(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"

    with atomic_write(target) as handle:
        handle.write("name,email\n")

    assert target.read_text(encoding="utf-8") == "name,email\n"
    assert _temp_files(tmp_path) == []


def test_replaces_old_content_completely(tmp_path: Path) -> None:
    target = tmp_path / "result.json"
    target.write_text("OLD CONTENT THAT IS LONGER", encoding="utf-8")

    with atomic_write(target) as handle:
        handle.write("[]")

    assert target.read_text(encoding="utf-8") == "[]"
    assert _temp_files(tmp_path) == []


def test_target_is_untouched_until_commit(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"
    target.write_text("old", encoding="utf-8")

    with atomic_write(target) as handle:
        handle.write("new")
        handle.flush()
        # While writing, the data lives only in the temp file next to the target.
        assert target.read_text(encoding="utf-8") == "old"
        temps = _temp_files(tmp_path)
        assert len(temps) == 1
        assert temps[0].parent == tmp_path
        assert temps[0].name.startswith(".result.csv.")
        assert temps[0].read_text(encoding="utf-8") == "new"

    assert target.read_text(encoding="utf-8") == "new"


def test_writes_utf8_and_keeps_lf_newlines_on_every_platform(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"

    with atomic_write(target) as handle:
        handle.write("jméno\nŽluťoučký kůň\n")

    assert target.read_bytes() == "jméno\nŽluťoučký kůň\n".encode("utf-8")


def test_close_happens_before_replace_in_same_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "result.csv"
    real_replace = os.replace
    calls: list[tuple[Path, Path, bool]] = []
    handles = []

    def spy_replace(src: Path, dst: Path) -> None:
        calls.append((Path(src), Path(dst), handles[0].closed))
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", spy_replace)

    with atomic_write(target) as handle:
        handles.append(handle)
        handle.write("data")

    assert len(calls) == 1
    src, dst, was_closed = calls[0]
    assert was_closed is True
    assert dst == target
    assert src.parent == target.parent
    assert src != target


# --- failure inside the with block ---------------------------------------


def test_data_error_in_body_keeps_old_target_and_propagates_unchanged(
    tmp_path: Path,
) -> None:
    target = tmp_path / "result.csv"
    target.write_text("old", encoding="utf-8")
    original = DataError("bad row", reason="bad_value")

    with pytest.raises(DataError) as caught:
        with atomic_write(target) as handle:
            handle.write("partial")
            raise original

    assert caught.value is original  # category is not changed to OutputError
    assert target.read_text(encoding="utf-8") == "old"
    assert _temp_files(tmp_path) == []


def test_error_in_body_does_not_create_new_target(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"

    with pytest.raises(RuntimeError):
        with atomic_write(target) as handle:
            handle.write("partial")
            raise RuntimeError("boom")

    assert not target.exists()
    assert _temp_files(tmp_path) == []


def test_keyboard_interrupt_also_cleans_up(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"
    target.write_text("old", encoding="utf-8")

    with pytest.raises(KeyboardInterrupt):
        with atomic_write(target) as handle:
            handle.write("partial")
            raise KeyboardInterrupt

    assert target.read_text(encoding="utf-8") == "old"
    assert _temp_files(tmp_path) == []


def test_os_error_while_writing_becomes_output_error_with_cause(
    tmp_path: Path,
) -> None:
    target = tmp_path / "result.csv"
    target.write_text("old", encoding="utf-8")
    disk_full = OSError(28, "No space left on device")

    with pytest.raises(OutputError) as caught:
        with atomic_write(target):
            raise disk_full

    assert caught.value.__cause__ is disk_full
    assert str(target) in str(caught.value)
    assert "write" in str(caught.value)
    assert not isinstance(caught.value, DataError)
    assert target.read_text(encoding="utf-8") == "old"
    assert _temp_files(tmp_path) == []


# --- failure during commit ------------------------------------------------


def test_replace_failure_keeps_old_target_and_removes_temp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "result.csv"
    target.write_text("old", encoding="utf-8")
    failure = PermissionError(13, "Access is denied")

    def failing_replace(src: Path, dst: Path) -> None:
        raise failure

    monkeypatch.setattr(os, "replace", failing_replace)

    with pytest.raises(OutputError) as caught:
        with atomic_write(target) as handle:
            handle.write("new")

    assert caught.value.__cause__ is failure
    assert "replace" in str(caught.value)
    assert target.read_text(encoding="utf-8") == "old"
    assert _temp_files(tmp_path) == []


def test_close_failure_stops_before_replace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "result.csv"
    target.write_text("old", encoding="utf-8")
    failure = OSError(5, "I/O error on flush")
    replace_called = False

    def spy_replace(src: Path, dst: Path) -> None:
        nonlocal replace_called
        replace_called = True

    monkeypatch.setattr(os, "replace", spy_replace)

    with pytest.raises(OutputError) as caught:
        with atomic_write(target) as handle:
            handle.write("new")
            real_close = handle.close

            def failing_close() -> None:
                real_close()  # release the descriptor, then report the failure
                raise failure

            handle.close = failing_close  # type: ignore[method-assign]

    assert caught.value.__cause__ is failure
    assert "close" in str(caught.value)
    assert replace_called is False
    assert target.read_text(encoding="utf-8") == "old"
    assert _temp_files(tmp_path) == []


def test_cleanup_failure_keeps_original_error_and_adds_note(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "result.csv"
    real_unlink = Path.unlink

    def failing_unlink(self: Path, missing_ok: bool = False) -> None:
        raise OSError(16, "Device or resource busy")

    monkeypatch.setattr(Path, "unlink", failing_unlink)

    with pytest.raises(RuntimeError, match="boom") as caught:
        with atomic_write(target) as handle:
            handle.write("partial")
            raise RuntimeError("boom")

    monkeypatch.setattr(Path, "unlink", real_unlink)
    notes = getattr(caught.value, "__notes__", [])
    assert any("could not be removed" in note for note in notes)
    assert not target.exists()


# --- invalid target -------------------------------------------------------


def test_missing_parent_directory_is_output_error_and_is_not_created(
    tmp_path: Path,
) -> None:
    target = tmp_path / "missing_dir" / "result.csv"

    with pytest.raises(OutputError, match="does not exist"):
        with atomic_write(target):
            pytest.fail("body must not run")

    assert not (tmp_path / "missing_dir").exists()


def test_target_that_is_a_directory_is_output_error(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"
    target.mkdir()

    with pytest.raises(OutputError, match="is a directory"):
        with atomic_write(target):
            pytest.fail("body must not run")

    assert target.is_dir()
    assert _temp_files(tmp_path) == []


def test_rejects_non_path_target(tmp_path: Path) -> None:
    with pytest.raises(TypeError):
        with atomic_write(str(tmp_path / "result.csv")):  # type: ignore[arg-type]
            pass


def test_rejects_unknown_encoding_before_creating_any_file(tmp_path: Path) -> None:
    with pytest.raises(LookupError):
        with atomic_write(tmp_path / "result.csv", encoding="no-such-codec"):
            pass

    assert list(tmp_path.iterdir()) == []
