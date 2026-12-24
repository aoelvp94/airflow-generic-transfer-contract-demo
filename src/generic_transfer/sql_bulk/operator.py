"""One dependency-light operator facade, matching generic_transfer.operator."""
from __future__ import annotations

from typing import Any

from .contracts import BulkReadable, BulkWritable, CopyResult, copy_to


class BulkCopyOperator:
    """Connect structural bulk hooks; SQL lifecycle tasks remain separate.

    Like GenericRecordTransfer this is a plain Python prototype, not a
    scheduler-integrated BaseOperator. It can be called inside a TaskFlow task.
    SQL must be trusted, never user-controlled: the PostgreSQL source can
    accept SQL that overrides COPY options despite matching format markers.
    """

    # Illustrative only: templating requires a future BaseOperator integration.
    template_fields = ("sql", "table")

    def __init__(
        self,
        *,
        source_hook: BulkReadable,
        destination_hook: BulkWritable,
        sql: str,
        table: str | tuple[str, ...],
    ) -> None:
        self.source_hook = source_hook
        self.destination_hook = destination_hook
        self.sql = sql
        self.table = table

    def execute(self, context: dict[str, Any] | None = None) -> CopyResult:
        return copy_to(
            self.source_hook, self.destination_hook, sql=self.sql, table=self.table
        )
