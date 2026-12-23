# singledispatch and hook Protocols

`functools.singledispatch` is a poor fit for choosing a copy strategy in this
repository. The experiment in
[examples/singledispatch_vs_protocol.py](../examples/singledispatch_vs_protocol.py)
is what that sentence is based on. `tests/unit/test_singledispatch_vs_protocol.py`
locks the observations. `just singledispatch-check` runs the tests on
CPython 3.10, 3.11, 3.12 and 3.13 (last run: 3.10.19, 3.11.14, 3.12.12 and
3.13.12, 6 passed on each) and the example on 3.12.

The hook classes in the example are fakes (`FakeS3Hook`, `FakeGCSHook`). They
are not Airflow's `S3Hook` or `GCSHook`.

## What singledispatch does here

Registering `generic_transfer.contract.FileCopyable` does match a structural
implementer. `OnlyCopy` and `FakeGCSHook` are not named in the registry. On 3.10
through 3.13, `singledispatch` still selects the `FileCopyable` function, because
it falls through to `issubclass` and `@runtime_checkable` Protocols are
structural on those versions. A new hook with `copy_files` does not need its
own `@register`.

`singledispatchmethod` has the same rule. The dispatch key is the first
argument after `self`, not the pair of arguments.

## Where it stops matching the operator

Two facts in the same run go the other way.

A hook that implements more than one protocol raises
`RuntimeError: Ambiguous dispatch` when both `FileCopyable` and
`BatchReadable` are registered. `FakeS3Hook` in the example implements
`copy_files`, `read_batches`, and `write_batches`. `isinstance` is true for
all three at once. `GenericFileTransfer` then checks `FileCopyable` and
`GenericRecordTransfer` checks the two batch protocols. The same object is
passed to both operators. `singledispatch` has to pick one function and
refuses when two registrations match.

There are two known ways out of the ambiguity, and the example runs both:

- Register the concrete class (`FakeS3Hook`). It comes first in the MRO, so
  it wins over both Protocol registrations. It works for that class only.
  `NewBothHook`, a new store with `copy_files` and `read_batches`, still raises
  `Ambiguous dispatch` until it gets its own registration. That is one
  registration per hook class, and with a source and a destination, per
  pair: the surface AIP-132 is removing.
- Register an intersection Protocol (`FileAndBatch`, both `FileCopyable` and
  `BatchReadable`). It resolves `FakeS3Hook` and `NewBothHook` without naming
  them. It still returns one answer per object, `file-and-batch`, whichever
  operator is asking. The file operator and the record operator need
  different answers about the same object, so the caller has to branch on
  the role again, which is the `isinstance` check the operator already does.
  Every new combination of protocols also needs its own intersection.

Legacy pair behaviour is not a property of one hook. `PAIR_POLICY` in
`shims/generic_all_pairs/pair_policy.py` gives `("s3", "s3")` marker policy
`copy` and layout `preserve`, and gives `("s3", "gcs")` marker policy
`skip_overlapping` and layout `join_source_key`. A registration on `FakeS3Hook`
returns `s3-source` for a `FakeS3Hook` destination and for a `FakeGCSHook`
destination. A registration on `FileCopyable` returns `file` for every store
that implements `copy_files`, so it cannot tell those two rows apart either.
Encoding the pair means a second dispatch, or the table that is already
there.

The operator in `src/generic_transfer/operator.py` does not consult that
table. It asks which protocols each hook implements for the role it is about
to use. That is a set of `isinstance` checks, not a function of one type.
The path copy in `src/aip132/path_ops.py` does not dispatch on hook classes
at all: `copy_path` takes two storage paths and branches on `samestore`.

## Result

`singledispatch` can see a Protocol. It still does not select a strategy
from a source and a destination together, and it cannot ask two protocol
questions about one object. Those are the decisions this repository actually
makes. Nested `singledispatch` can spell a nominal pair, at one registration
per concrete class per side, which is the per-pair surface AIP-132 is
replacing.
