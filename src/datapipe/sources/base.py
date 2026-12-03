"""Protocol definition for lazy DataPipe input sources."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Protocol

from datapipe.model import Record
from datapipe.runtime import RunContext

__all__ = ["DataSource"]


class DataSource(Protocol):
    """Streaming data source providing schema metadata and lazy record iteration."""

    def header(self) -> tuple[str, ...] | None:
        """Return known column names as a tuple, or None when schema is dynamic."""
        ...

    def read(self, context: RunContext) -> Iterator[Record]:
        """Return a lazy iterator of validated Records using ``context`` for skips."""
        ...
