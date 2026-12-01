"""Structural capabilities for raw database bulk streams."""
from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Protocol, runtime_checkable


@dataclass(frozen=True)
class BulkFormat:
    """An explicit wire agreement, not a promise of compatible table schemas."""

    dialect: str
    representation: str
    encoding: str


@dataclass(frozen=True)
class CopyResult:
    bytes_written: int
    chunks_written: int
    rows: int | None = None


@runtime_checkable
class BulkReadable(Protocol):
    bulk_format: BulkFormat

    def iter_copy_out(self, sql: str) -> Iterator[bytes]: ...


@runtime_checkable
class BulkWritable(Protocol):
    bulk_format: BulkFormat

    def copy_in(self, table: str | tuple[str, ...], chunks: Iterator[bytes]) -> CopyResult: ...


def copy_to(
    source: BulkReadable,
    destination: BulkWritable,
    *,
    sql: str,
    table: str | tuple[str, ...],
) -> CopyResult:
    """Validate before opening either stream; close the source even on sink failure.

    SQL must be trusted, never user-controlled. The PostgreSQL adapter encloses
    it verbatim, so it can override COPY options despite matching markers.

    A sink must consume the iterator synchronously to exhaustion on success and
    roll back its writes on failure. Source iterators must release resources on
    close. No buffering, format conversion or distributed transaction lives here.
    """
    if not isinstance(source, BulkReadable):
        raise TypeError("source must provide bulk_format and iter_copy_out(sql)")
    if not isinstance(destination, BulkWritable):
        raise TypeError("destination must provide bulk_format and copy_in(table, chunks)")
    source_format = source.bulk_format
    destination_format = destination.bulk_format
    if (
        not isinstance(source_format, BulkFormat)
        or not isinstance(destination_format, BulkFormat)
        or not all((source_format.dialect, source_format.representation, source_format.encoding))
        or source_format != destination_format
    ):
        raise ValueError(
            f"Incompatible bulk formats: {source_format!r} -> {destination_format!r}; "
            "raw pass-through requires an explicit matching dialect, representation and encoding"
        )
    chunks = source.iter_copy_out(sql)
    try:
        return destination.copy_in(table, chunks)
    finally:
        close = getattr(chunks, "close", None)
        if close is not None:
            close()
