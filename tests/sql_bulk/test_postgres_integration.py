from __future__ import annotations

from collections.abc import Iterator

import pytest

from generic_transfer.sql_bulk import BulkCopyOperator, PostgresBulkHook, copy_to

from .conformance import BulkContract

pytestmark = pytest.mark.integration

# JSON literal null and SQL NULL are distinct; array elements and whole arrays
# may be NULL. Tabs, newlines, backslashes, Unicode and COPY's null token round-trip.
_SEED = r"""
INSERT INTO source_data VALUES
(1, ARRAY[1,NULL,3], '{"key":[1,null,"line"]}', E'tab\tnewline\nslash\\ café'),
(2, NULL, NULL, NULL),
(3, ARRAY[]::integer[], 'null', E'\\N'),
(4, ARRAY[NULL]::integer[], '{"quote":"\"","slash":"\\"}', '')
"""
_QUERY = "SELECT id, numbers, payload, note FROM source_data ORDER BY id"
_TABLE = ("odd.schema", 'target"; DROP TABLE sentinel; --')


class PostgresCase:
    table = _TABLE
    query = _QUERY

    def __init__(self, hooks):
        self.hooks = hooks
        self.source, self.destination = map(PostgresBulkHook, hooks)

    def seed(self, count):
        from psycopg import sql

        with self.hooks[0].get_conn() as conn:
            conn.execute("DROP TABLE IF EXISTS source_data")
            conn.execute("CREATE TABLE source_data (id integer, numbers integer[], payload json, note text)")
            if count:
                conn.execute(_SEED)
            if count > 4:
                conn.execute("""
                    INSERT INTO source_data
                    SELECT n, ARRAY[n,NULL,-n], json_build_object('n', n), repeat('x', 128)
                    FROM generate_series(5, %s) AS n
                """, (count,))
        with self.hooks[1].get_conn() as conn:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(_TABLE[0])))
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(_TABLE[0])))
            conn.execute(sql.SQL("CREATE TABLE {} (id integer, numbers integer[], payload json, note text)")
                         .format(sql.Identifier(*_TABLE)))
            conn.execute("CREATE TABLE IF NOT EXISTS sentinel (id integer)")

    def count(self):
        from psycopg import sql

        with self.hooks[1].get_conn() as conn:
            conn.execute("SELECT count(*) FROM sentinel")  # Identifier quoting protected this table.
            return conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(*_TABLE))).fetchone()[0]

    def assert_equal(self):
        from psycopg import sql

        fingerprints = []
        for hook, table in zip(self.hooks, [("source_data",), _TABLE]):
            with hook.get_conn() as conn:
                fingerprints.append(conn.execute(sql.SQL("""
                    SELECT count(*), md5(string_agg(md5(ROW(id,numbers,payload,note)::text), '' ORDER BY id)),
                           count(*) FILTER (WHERE numbers IS NULL),
                           count(*) FILTER (WHERE payload IS NULL),
                           count(*) FILTER (WHERE note IS NULL)
                    FROM {}
                """).format(sql.Identifier(*table))).fetchone())
        assert fingerprints[0] == fingerprints[1]
        assert fingerprints[0][2:] == (1, 1, 1)

    def assert_connections_closed(self):
        assert all(conn.closed for hook in self.hooks for conn in hook.connections)


@pytest.fixture
def bulk_case(postgres_pair):
    return PostgresCase(postgres_pair)


class TestPostgresBulkContract(BulkContract):
    pass


def test_three_hundred_thousand_rows_without_row_materialization(bulk_case):
    bulk_case.seed(300_000)

    class ObservedSource:
        bulk_format = bulk_case.source.bulk_format
        outstanding = 0
        blocks = 0
        bytes_read = 0

        def iter_copy_out(self, sql):
            for block in bulk_case.source.iter_copy_out(sql):
                assert self.outstanding == 0, "read-ahead buffering"
                assert isinstance(block, bytes)
                self.outstanding += 1
                self.blocks += 1
                self.bytes_read += len(block)
                yield block

    source = ObservedSource()

    class ObservedDestination:
        bulk_format = bulk_case.destination.bulk_format

        def copy_in(self, table, chunks):
            def acknowledged() -> Iterator[bytes]:
                for block in chunks:
                    yield block
                    source.outstanding -= 1
            return bulk_case.destination.copy_in(table, acknowledged())

    result = BulkCopyOperator(
        source_hook=source, destination_hook=ObservedDestination(),
        sql=bulk_case.query, table=bulk_case.table,
    ).execute()
    assert result.rows == 300_000
    assert result.bytes_written == source.bytes_read > 0
    assert source.outstanding == 0
    assert result.chunks_written == source.blocks
    assert bulk_case.count() == 300_000
    bulk_case.assert_equal()
    bulk_case.assert_connections_closed()


def test_destination_error_closes_source_and_rolls_back(bulk_case):
    import psycopg
    from psycopg import sql

    bulk_case.seed(4)
    with bulk_case.hooks[1].get_conn() as conn:
        conn.execute(sql.SQL("ALTER TABLE {} ADD CHECK (id < 3)").format(sql.Identifier(*_TABLE)))
    with pytest.raises(psycopg.errors.CheckViolation):
        copy_to(bulk_case.source, bulk_case.destination, sql=bulk_case.query, table=_TABLE)
    assert bulk_case.count() == 0
    bulk_case.assert_connections_closed()


@pytest.mark.parametrize("autocommit", [False, True])
def test_copy_in_is_atomic_even_for_autocommit_hook(postgres_pair, bulk_case, autocommit):
    import psycopg

    bulk_case.seed(0)

    class Hook:
        def get_conn(self):
            conn = postgres_pair[1].get_conn()
            conn.autocommit = autocommit
            return conn

    with pytest.raises(psycopg.errors.InvalidTextRepresentation):
        PostgresBulkHook(Hook()).copy_in(_TABLE, iter([b"1\t{1}\t{}\tgood\n", b"invalid\n"]))
    assert bulk_case.count() == 0
    bulk_case.assert_connections_closed()


def test_active_transaction_rejected_without_closing_it(postgres_pair):
    conn = postgres_pair[0].get_conn()
    try:
        conn.execute("SELECT 1")

        class Hook:
            def get_conn(self):
                return conn

        with pytest.raises(ValueError, match="dedicated idle"):
            next(PostgresBulkHook(Hook()).iter_copy_out("SELECT 1"))
        assert not conn.closed
    finally:
        conn.rollback()
        conn.close()


def test_trusted_sql_can_override_copy_options(postgres_pair):
    source = PostgresBulkHook(postgres_pair[0])
    # This trusted SQL intentionally escapes the wrapper and comments out its
    # suffix. CSV quotes the comma; ordinary text COPY would emit a,b unquoted.
    query = "SELECT 'a,b'::text) TO STDOUT WITH (FORMAT CSV) --"
    assert b"".join(source.iter_copy_out(query)) == b'"a,b"\n'
    assert source.bulk_format.representation == "copy-text-v1"
    assert all(conn.closed for conn in postgres_pair[0].connections)
