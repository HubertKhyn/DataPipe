"""Atomic replacement of a single output file (D1).

The target file is never written directly. Data goes to a uniquely named
temporary file in the same directory as the target; only after the temporary
file has been completely written and closed is it moved over the target with
``os.replace``. If anything fails before that moment, the temporary file is
removed and the original target (if any) stays byte-for-byte unchanged.

Guarantees and non-guarantees:

* One target per call. There is no transaction spanning several files.
* ``os.replace`` within one directory swaps the file in a single step, so a
  reader sees either the complete old file or the complete new file.
* No ``fsync``: after an OS crash or power loss the new content may be lost.
* The parent directory is never created; a missing parent is ``OutputError``.
"""

from __future__ import annotations

import codecs
import os
import secrets
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import TextIO

from datapipe.errors import OutputError

__all__ = ["atomic_write"]

TEMP_SUFFIX = ".tmp"
"""Suffix of temporary files; together with the leading dot it marks them clearly."""

_MAX_NAME_ATTEMPTS = 100
_MAX_PREFIX_LENGTH = 100
_ALLOWED_NEWLINES: frozenset[str | None] = frozenset({None, "", "\n", "\r", "\r\n"})

# O_EXCL makes creation fail instead of opening an existing file (no collisions,
# no symlink tricks). O_BINARY (Windows only) stops the C runtime from turning
# "\n" into "\r\n" behind the back of the text layer.
_OPEN_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)

# 0o666 filtered by the process umask gives the same permissions as a normally
# created file (typically 0o644). tempfile.mkstemp would force 0o600 instead.
_FILE_PERMISSIONS = 0o666


@contextmanager
def atomic_write(
    target: Path,
    *,
    encoding: str = "utf-8",
    newline: str | None = "",
) -> Iterator[TextIO]:
    """Open a text handle whose content atomically replaces ``target`` on success.

    Usage::

        with atomic_write(path) as handle:
            handle.write("...")

    The order on success is: body finishes -> handle closed (and flushed) ->
    ``os.replace(temp, target)``. On any exception the temporary file is
    removed and the exception propagates:

    * ``OSError`` raised while writing, closing or replacing becomes
      ``OutputError`` naming the target and the operation, chained with
      ``raise ... from``.
    * Any other exception (``DataError``, ``PluginError``, ``KeyboardInterrupt``…)
      propagates unchanged, so the caller keeps its original category.
    * If cleanup itself fails, the original exception stays the one raised and
      the cleanup failure is attached to it as a note.

    ``newline=""`` (the default) writes ``"\\n"`` unchanged on every platform,
    which is also what the ``csv`` module requires.
    """
    if not isinstance(target, Path):
        raise TypeError(f"target must be a Path, got {type(target).__name__}")
    codecs.lookup(encoding)  # unknown encoding -> LookupError before any file exists
    if newline not in _ALLOWED_NEWLINES:
        raise ValueError(f"illegal newline value: {newline!r}")

    parent = target.parent
    if not parent.is_dir():
        raise OutputError(
            f"Cannot write output {target}: directory {parent} does not exist"
        )
    if target.is_dir():
        raise OutputError(f"Cannot write output {target}: target is a directory")

    temp_path, fd = _create_temp_file(target)
    try:
        handle = os.fdopen(fd, "w", encoding=encoding, newline=newline)
    except BaseException as error:
        with suppress(OSError):
            os.close(fd)
        _discard_temp_file(temp_path, error)
        if isinstance(error, OSError):
            raise _output_error(target, "open temporary file", error) from error
        raise

    try:
        try:
            yield handle
        except OSError as error:
            raise _output_error(target, "write", error) from error
        _run_step(target, "close", handle.close)
        _run_step(target, "replace", lambda: os.replace(temp_path, target))
    except BaseException as error:
        _abort(handle, temp_path, error)
        raise


def _create_temp_file(target: Path) -> tuple[Path, int]:
    """Create a new, uniquely named temporary file next to ``target``."""
    prefix = f".{target.name[:_MAX_PREFIX_LENGTH]}."
    for _ in range(_MAX_NAME_ATTEMPTS):
        candidate = target.parent / f"{prefix}{secrets.token_hex(8)}{TEMP_SUFFIX}"
        try:
            fd = os.open(candidate, _OPEN_FLAGS, _FILE_PERMISSIONS)
        except FileExistsError:
            continue
        except OSError as error:
            raise _output_error(target, "create temporary file", error) from error
        return candidate, fd
    raise OutputError(
        f"Cannot write output {target}: no free temporary file name "
        f"after {_MAX_NAME_ATTEMPTS} attempts"
    )


def _run_step(target: Path, operation: str, action: Callable[[], object]) -> None:
    """Run one commit step, translating a physical OSError into OutputError."""
    try:
        action()
    except OSError as error:
        raise _output_error(target, operation, error) from error


def _output_error(target: Path, operation: str, cause: OSError) -> OutputError:
    """Build an OutputError that names the target and the failed operation."""
    return OutputError(f"Cannot write output {target}: {operation} failed: {cause}")


def _abort(handle: TextIO, temp_path: Path, error: BaseException) -> None:
    """Close the handle and remove the temp file without hiding ``error``."""
    if not handle.closed:
        try:
            handle.close()
        except Exception as close_error:  # noqa: BLE001 - only reported as a note
            error.add_note(
                f"Closing temporary file {temp_path} also failed: {close_error!r}"
            )
    _discard_temp_file(temp_path, error)


def _discard_temp_file(temp_path: Path, error: BaseException) -> None:
    """Remove the temporary file; a failure is attached to ``error`` as a note."""
    try:
        temp_path.unlink(missing_ok=True)
    except OSError as cleanup_error:
        error.add_note(
            f"Temporary file {temp_path} could not be removed: {cleanup_error!r}"
        )
