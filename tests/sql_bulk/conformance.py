"""Reusable bulk contract behavior; concrete backends supply bulk_case.

The fixture provides source/destination capabilities, a trusted query, a
quoted target, and backend-specific seed/count helpers. No storage harness
or file-transfer code is imported.
"""
import pytest

from generic_transfer.sql_bulk import BulkCopyOperator, BulkReadable, BulkWritable


class BulkContract:
    def test_capabilities(self, bulk_case):
        assert isinstance(bulk_case.source, BulkReadable)
        assert isinstance(bulk_case.destination, BulkWritable)

    def test_empty_stream(self, bulk_case):
        bulk_case.seed(0)
        result = bulk_case.source.copy_to(
            bulk_case.destination, sql=bulk_case.query, table=bulk_case.table
        )
        assert result.rows == 0
        assert result.bytes_written == 0
        assert bulk_case.count() == 0
        bulk_case.assert_connections_closed()

    def test_roundtrip(self, bulk_case):
        bulk_case.seed(4)
        result = BulkCopyOperator(
            source_hook=bulk_case.source, destination_hook=bulk_case.destination,
            sql=bulk_case.query, table=bulk_case.table,
        ).execute()
        assert result.rows == 4
        assert result.bytes_written > 0
        assert bulk_case.count() == 4
        bulk_case.assert_equal()
        bulk_case.assert_connections_closed()

    def test_source_failure_rolls_back_destination(self, bulk_case):
        bulk_case.seed(4)

        def broken():
            yield b"9\t{1,NULL}\t{}\ttext\n"
            raise RuntimeError("source interrupted")

        with pytest.raises(RuntimeError, match="source interrupted"):
            bulk_case.destination.copy_in(bulk_case.table, broken())
        assert bulk_case.count() == 0
        bulk_case.assert_connections_closed()
