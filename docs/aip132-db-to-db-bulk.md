# Experimental database-to-database bulk copy

`generic_transfer.sql_bulk` adds two structural, `runtime_checkable`
capabilities: `BulkReadable.iter_copy_out(sql) -> Iterator[bytes]` and
`BulkWritable.copy_in(table, chunks) -> CopyResult`. Both expose a `BulkFormat`
with dialect, representation and encoding. `copy_to` rejects missing
capabilities and incompatible or unknown formats before either stream opens.
The generic `BulkCopyOperator` delegates to that helper. Like this repo's
`GenericRecordTransfer`, it is a plain Python facade callable from a TaskFlow
task, not a scheduler-integrated `BaseOperator`.

`PostgresBulkHook` wraps a hook-like object with `get_conn()`. It never builds
connection strings and requires dedicated, idle **psycopg 3** connections,
not psycopg2 connections. Accepted connections are owned by the adapter:
transaction contexts commit on success, roll back on error (including an
autocommit connection), and close the connection. An already active
transaction is rejected without closing the caller's connection. Source and
destination must use distinct connections. Do not pass a shared connection
or one with pending SQL work.

```python
from generic_transfer.sql_bulk import BulkCopyOperator, PostgresBulkHook


def copy_orders(source_hook, destination_hook):
    # The supplied hooks create dedicated psycopg 3 connections in get_conn().
    source = PostgresBulkHook(source_hook)
    destination = PostgresBulkHook(destination_hook)
    return source.copy_to(
        destination,
        sql="SELECT id, attributes, tags FROM orders",
        table=("staging", "orders"),
    )


def copy_orders_with_operator(source_hook, destination_hook):
    return BulkCopyOperator(
        source_hook=PostgresBulkHook(source_hook),
        destination_hook=PostgresBulkHook(destination_hook),
        sql="SELECT id, attributes, tags FROM orders",
        table=("staging", "orders"),
    ).execute()
```

The source SQL is trusted task SQL, composed as the query in `COPY (...) TO
STDOUT`. It must never be user-controlled: it is enclosed verbatim and can
escape the subquery and override COPY options (for example by closing the
parenthesis and commenting out the wrapper's suffix). Matching format markers
do not validate the actual output of that SQL. This experiment keeps that
trusted-SQL boundary rather than adding an incomplete SQL parser; an integration
test documents the override. It is not a table name or a parameter-binding API. Destination
identifiers use `psycopg.sql.Identifier`; pass a tuple for schema-qualified
names. A string containing a dot is one literal identifier. Tables must
already exist, and source column order and destination types must agree.

The adapter uses PostgreSQL text COPY with explicit UTF-8 encoding. Both
transactions set local ISO date style, PostgreSQL interval style, UTC,
`extra_float_digits=3` and hex bytea output. The format marker is an opt-in
agreement for that representation, not automatic proof that schemas, custom
types or different PostgreSQL-family products are compatible. There is no
cross-engine conversion or schema inference.

The source yields raw COPY blocks and the destination writes each block
before pulling the next. There is no row decoding, result-list collection,
client temporary file or thread/queue producer. Client buffering depends on
one COPY block (potentially a large row) and the driver's buffers, not total
row count. `CopyResult` counts bytes and chunks independently, and its optional `rows`
field reports the destination cursor row count after COPY. Other hooks may
leave `rows=None`; chunk count must not be interpreted as row count. On a sink failure,
`copy_to` closes the source iterator; both adapter transactions unwind.
There is no distributed commit: source completion and destination commit
are independent. Retrying an append can duplicate rows. This experiment
makes no exactly-once or measured peak-memory claim.

## Mapping to hook APIs

- A future `PostgresHook.copy_to(other_hook, sql, table)` can delegate to this
  hook-side helper. The operator needs no source/destination pair branch.
  The wrapper here is experimental and does not patch the installed provider.
- `DbApiHook.bulk_dump` / `bulk_load` express the related export/import
  capability using files. These stream protocols demonstrate a possible
  complementary contract without claiming those existing methods already
  accept iterators or changing their behavior.
- A hook-source extension of `SQLBulkLoadOperator` could negotiate the same
  two capabilities instead of requiring a file source. This prototype does
  not implement or claim a current upstream operator API.

Truncate, schema creation and staging-to-main moves stay ordinary SQL tasks
with their own committed transactions. For example: a SQL task prepares and
truncates staging, a copy task appends into staging, then a separate SQL task
moves staging into main. `TRUNCATE` holds an `ACCESS EXCLUSIVE` lock until its
transaction ends; putting it in the copy transaction would hold that lock
throughout the transfer. Concurrent staging use and retry policy are caller
responsibilities. The operator has no truncate, DDL, merge or promotion flags.

Cross-engine wire formats and conversion are out of scope. Arrow/ADBC is
complementary and handled by the existing separate batch adapter/experiments;
this module adds no Arrow/ADBC dependency or behavior.

## Run

The root `justfile` is shared with other open experiments and is untouched.
Use this experiment's recipes from the repository root:

```bash
just --justfile experiments/sql_bulk/justfile aip132-sql-bulk-install
just --justfile experiments/sql_bulk/justfile aip132-sql-bulk-test
just --justfile experiments/sql_bulk/justfile aip132-sql-bulk-integration
```

The optional `sql-bulk` extra adds only `psycopg[binary]>=3.1,<4`. The isolated
venv also installs the existing `dev` extra. Integration uses Docker Compose
with two `postgres:16` containers, unique project names and dynamic loopback
ports; its fixture removes only its own containers and volumes. Missing
psycopg or unavailable Docker skips the suite; a startup or test failure with
an available daemon fails rather than silently skipping.

The new `BulkContract` mixin is independent of the storage conformance suite.
PostgreSQL implements its capability, empty-stream, round-trip and rollback
checks. Additional integration checks cover 300,000 rows (server-side seed
and fingerprints), arrays including NULL elements, JSON including JSON null,
SQL NULL, escaping/Unicode, identifier quoting, sink errors, autocommit
rollback and active-transaction rejection. The large-copy check enforces no
read-ahead at the capability boundary; it is not an RSS benchmark.

Reference: [psycopg block COPY](https://www.psycopg.org/psycopg3/docs/basic/copy.html)
and [PostgreSQL COPY](https://www.postgresql.org/docs/16/sql-copy.html).
