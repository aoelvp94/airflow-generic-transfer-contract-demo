"""PostgreSQL text COPY blocks over dedicated psycopg 3 hook connections."""
from __future__ import annotations

from collections.abc import Iterator
from typing import TYPE_CHECKING, Protocol

from .contracts import BulkFormat, BulkWritable, CopyResult, copy_to

if TYPE_CHECKING:
    import psycopg


class ConnectionHook(Protocol):
    def get_conn(self) -> psycopg.Connection: ...


POSTGRES_TEXT = BulkFormat("postgresql", "copy-text-v1", "utf-8")
# Normalize text output/input settings on both ends, without changing hook-wide
# session defaults. The destination schema and query column order remain caller-owned.
_SETTINGS = """
SET LOCAL DateStyle = 'ISO, YMD';
SET LOCAL IntervalStyle = 'postgres';
SET LOCAL TimeZone = 'UTC';
SET LOCAL extra_float_digits = 3;
SET LOCAL bytea_output = 'hex'
"""


class PostgresBulkHook:
    """Adapt get_conn() to bulk capabilities; no connection strings are built here.

    get_conn() must return a dedicated, idle psycopg 3 connection. Accepted
    connections are committed/rolled back and closed here; never share one
    connection between source and destination. An already active transaction
    is rejected without closing it. SQL is trusted task SQL, not an identifier.
    """

    bulk_format = POSTGRES_TEXT

    def __init__(self, hook: ConnectionHook) -> None:
        self.hook = hook

    def _connection(self):
        import psycopg
        from psycopg.pq import TransactionStatus

        conn = self.hook.get_conn()
        if not isinstance(conn, psycopg.Connection):
            raise TypeError("get_conn() must return a psycopg 3 Connection")
        if conn.info.transaction_status != TransactionStatus.IDLE:
            raise ValueError("bulk COPY requires a dedicated idle connection")
        return conn

    def iter_copy_out(self, sql: str) -> Iterator[bytes]:
        from psycopg import sql as psql

        statement = psql.SQL(
            "COPY ({}) TO STDOUT WITH (FORMAT TEXT, ENCODING 'UTF8')"
        ).format(psql.SQL(sql))
        with self._connection() as conn, conn.transaction(), conn.cursor() as cursor:
            cursor.execute(_SETTINGS)
            with cursor.copy(statement) as stream:
                for block in stream:
                    yield bytes(block)

    def copy_in(self, table: str | tuple[str, ...], chunks: Iterator[bytes]) -> CopyResult:
        from psycopg import sql

        parts = (table,) if isinstance(table, str) else table
        if not parts or any(not isinstance(part, str) or not part for part in parts):
            raise ValueError("table must contain nonempty identifier components")
        statement = sql.SQL(
            "COPY {} FROM STDIN WITH (FORMAT TEXT, ENCODING 'UTF8')"
        ).format(sql.Identifier(*parts))
        byte_count = chunk_count = 0
        with self._connection() as conn, conn.transaction(), conn.cursor() as cursor:
            cursor.execute(_SETTINGS)
            with cursor.copy(statement) as stream:
                for chunk in chunks:
                    stream.write(chunk)
                    byte_count += len(chunk)
                    chunk_count += 1
        return CopyResult(byte_count, chunk_count)

    def copy_to(
        self, other_hook: BulkWritable, *, sql: str, table: str | tuple[str, ...]
    ) -> CopyResult:
        return copy_to(self, other_hook, sql=sql, table=table)
