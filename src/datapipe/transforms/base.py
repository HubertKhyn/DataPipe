"""Shared transform type definitions."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import TypeAlias

from datapipe.model import Record
from datapipe.runtime import RunContext

RowTransform: TypeAlias = Callable[[Iterator[Record], RunContext], Iterator[Record]]

__all__ = ["RowTransform"]
