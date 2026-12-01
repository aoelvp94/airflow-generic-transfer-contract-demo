from __future__ import annotations

import pytest

from generic_transfer.sql_bulk import (
    BulkCopyOperator,
    BulkFormat,
    BulkReadable,
    BulkWritable,
    CopyResult,
    PostgresBulkHook,
    copy_to,
)

FORMAT = BulkFormat("test-db", "raw-v1", "utf-8")


class Source:
    bulk_format = FORMAT

    def __init__(self):
        self.opened = False
        self.closed = False
        self.outstanding = False

    def iter_copy_out(self, sql):
        self.opened = True
        try:
            for block in (b"first\n", b"second\n"):
                assert not self.outstanding, "source was read ahead of the sink"
                self.outstanding = True
                yield block
        finally:
            self.closed = True


class Sink:
    bulk_format = FORMAT

    def __init__(self, source):
        self.source = source
        self.received = []

    def copy_in(self, table, chunks):
        for block in chunks:
            self.received.append(block)
            self.source.outstanding = False
        return CopyResult(sum(map(len, self.received)), len(self.received))


def test_structural_conformance():
    source = Source()
    assert isinstance(source, BulkReadable)
    assert isinstance(Sink(source), BulkWritable)
    hook = PostgresBulkHook(object())
    assert isinstance(hook, BulkReadable)
    assert isinstance(hook, BulkWritable)
    assert not isinstance(object(), BulkReadable)
    assert not isinstance(object(), BulkWritable)


def test_generic_operator_streams_without_read_ahead():
    source = Source()
    sink = Sink(source)
    result = BulkCopyOperator(
        source_hook=source, destination_hook=sink, sql="query", table="target"
    ).execute({})
    assert result == CopyResult(13, 2)
    assert sink.received == [b"first\n", b"second\n"]
    assert source.closed


@pytest.mark.parametrize("fmt", [
    BulkFormat("other-db", "raw-v1", "utf-8"),
    BulkFormat("test-db", "csv", "utf-8"),
    BulkFormat("test-db", "raw-v1", "latin-1"),
    BulkFormat("", "", ""),
    None,
    "unknown",
])
def test_format_mismatch_fails_before_io(fmt):
    source = Source()
    sink = Sink(source)
    sink.bulk_format = fmt
    with pytest.raises(ValueError, match="Incompatible bulk formats"):
        copy_to(source, sink, sql="query", table="target")
    assert not source.opened
    assert sink.received == []


@pytest.mark.parametrize("role", ["source", "destination"])
def test_missing_capability_is_clear(role):
    source = Source()
    sink = Sink(source)
    with pytest.raises(TypeError, match=role):
        copy_to(object() if role == "source" else source,
                object() if role == "destination" else sink,
                sql="query", table="target")


def test_source_closed_when_sink_fails_midstream():
    source = Source()

    class FailedSink:
        bulk_format = FORMAT

        def copy_in(self, table, chunks):
            next(chunks)
            raise RuntimeError("sink failed")

    with pytest.raises(RuntimeError, match="sink failed"):
        copy_to(source, FailedSink(), sql="query", table="target")
    assert source.closed


def test_source_closed_when_sink_does_not_start_reading():
    class Closeable:
        closed = False

        def __iter__(self):
            return self

        def __next__(self):
            raise AssertionError("must not read")

        def close(self):
            self.closed = True

    chunks = Closeable()

    class UnopenedSource:
        bulk_format = FORMAT

        def iter_copy_out(self, sql):
            return chunks

    class FailedSink:
        bulk_format = FORMAT

        def copy_in(self, table, chunks):
            raise RuntimeError("open failed")

    with pytest.raises(RuntimeError, match="open failed"):
        copy_to(UnopenedSource(), FailedSink(), sql="query", table="target")
    assert chunks.closed


def test_hook_copy_to_uses_same_contract():
    class SourceHook(PostgresBulkHook):
        bulk_format = FORMAT

        def iter_copy_out(self, sql):
            yield b"value\n"

    class Destination:
        bulk_format = FORMAT

        def copy_in(self, table, chunks):
            assert table == ("schema", "table")
            assert list(chunks) == [b"value\n"]
            return CopyResult(6, 1)

    assert SourceHook(object()).copy_to(
        Destination(), sql="query", table=("schema", "table")
    ) == CopyResult(6, 1)


def test_copy_result_keeps_positional_compatibility():
    assert CopyResult(13, 2).rows is None
    assert CopyResult(13, 2, 4).rows == 4


@pytest.mark.parametrize("has_close", [False, True])
def test_wrong_connection_type_is_closed_if_possible(has_close):
    pytest.importorskip("psycopg")
    closed = []

    class UnsupportedConnection:
        pass

    conn = UnsupportedConnection()
    if has_close:
        conn.close = lambda: closed.append(True)

    class Hook:
        def get_conn(self):
            return conn

    with pytest.raises(TypeError, match="psycopg 3 Connection"):
        next(PostgresBulkHook(Hook()).iter_copy_out("SELECT 1"))
    assert closed == ([True] if has_close else [])
