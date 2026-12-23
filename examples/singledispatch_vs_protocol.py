"""``functools.singledispatch`` next to the repository's Protocol checks.

Run from the repository root::

    python examples/singledispatch_vs_protocol.py

The functions are what ``tests/unit/test_singledispatch_vs_protocol.py`` asserts.
"""

from __future__ import annotations

import importlib.util
import sys
from functools import singledispatch, singledispatchmethod
from pathlib import Path
from typing import Protocol, runtime_checkable

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from generic_transfer.contract import BatchReadable, BatchWritable, FileCopyable  # noqa: E402
from generic_transfer.operator import GenericFileTransfer, GenericRecordTransfer  # noqa: E402


class FakeS3Hook:
    """Implements the file protocol and both record protocols."""

    def copy_files(self, **params: object) -> str:
        return "s3"

    def read_batches(self, **params: object):
        yield {"system": "s3"}

    def write_batches(self, batches: object, **params: object) -> str:
        del batches, params
        return "s3-write"


class FakeGCSHook:
    """Implements only the file protocol. Not registered with singledispatch by name."""

    def copy_files(self, **params: object) -> str:
        return "gcs"


class OnlyCopy:
    """A third store. Nothing registers this class."""

    def copy_files(self, **params: object) -> str:
        return "new"


class NewBothHook:
    """A new store with the file protocol and batch reads. Nothing registers this class."""

    def copy_files(self, **params: object) -> str:
        return "new-both"

    def read_batches(self, **params: object):
        yield {"system": "new-both"}


@singledispatch
def by_protocol(hook: object) -> str:
    return "default"


@by_protocol.register
def _by_file_protocol(hook: FileCopyable) -> str:
    del hook
    return "file"


@singledispatch
def by_either_protocol(hook: object) -> str:
    return "default"


@by_either_protocol.register
def _either_file(hook: FileCopyable) -> str:
    del hook
    return "file"


@by_either_protocol.register
def _either_batch(hook: BatchReadable) -> str:
    del hook
    return "batch"


# Workaround 1: register the concrete class. It is first in the MRO, so it
# wins over both Protocol registrations, but only for that class.
@singledispatch
def by_concrete_class(hook: object) -> str:
    return "default"


@by_concrete_class.register
def _concrete_file(hook: FileCopyable) -> str:
    del hook
    return "file"


@by_concrete_class.register
def _concrete_batch(hook: BatchReadable) -> str:
    del hook
    return "batch"


@by_concrete_class.register(FakeS3Hook)
def _concrete_s3(hook: FakeS3Hook) -> str:
    del hook
    return "s3-concrete"


# Workaround 2: register an intersection Protocol. It resolves every hook that
# implements both, but it returns one answer per object, whatever the role.
@runtime_checkable
class FileAndBatch(FileCopyable, BatchReadable, Protocol):
    """Both the file protocol and batch reads."""


@singledispatch
def by_intersection(hook: object) -> str:
    return "default"


@by_intersection.register
def _intersection_file(hook: FileCopyable) -> str:
    del hook
    return "file"


@by_intersection.register
def _intersection_batch(hook: BatchReadable) -> str:
    del hook
    return "batch"


@by_intersection.register
def _intersection_both(hook: FileAndBatch) -> str:
    del hook
    return "file-and-batch"


def ambiguity_workarounds() -> dict[str, str]:
    """What each workaround returns for the registered and a new two-protocol hook."""
    results: dict[str, str] = {}
    for label, func in (("concrete", by_concrete_class), ("intersection", by_intersection)):
        for name, hook in (("FakeS3Hook", FakeS3Hook()), ("NewBothHook", NewBothHook())):
            try:
                results[f"{label}:{name}"] = func(hook)
            except RuntimeError as exc:
                results[f"{label}:{name}"] = type(exc).__name__
    return results


@singledispatch
def by_source(src: object, dst: object) -> str:
    del dst
    return f"unregistered:{type(src).__name__}"


@by_source.register(FakeS3Hook)
def _by_s3_source(src: FakeS3Hook, dst: object) -> str:
    del src, dst
    return "s3-source"


class Chooser:
    """``singledispatchmethod`` still keys off the first argument after ``self``."""

    @singledispatchmethod
    def strategy(self, src: object, dst: object) -> str:
        del dst
        return f"method-default:{type(src).__name__}"

    @strategy.register(FakeS3Hook)
    def _s3(self, src: FakeS3Hook, dst: object) -> str:
        del src, dst
        return "method-s3-source"


def load_pair_policy() -> dict[tuple[str, str], dict[str, str]]:
    """Load ``PAIR_POLICY`` without importing the shim package."""
    path = ROOT / "shims" / "generic_all_pairs" / "pair_policy.py"
    spec = importlib.util.spec_from_file_location("aip132_pair_policy", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.PAIR_POLICY


def protocols_of(hook: object) -> dict[str, bool]:
    """Independent ``isinstance`` checks. Several may be true at once."""
    return {
        "file": isinstance(hook, FileCopyable),
        "batch_read": isinstance(hook, BatchReadable),
        "batch_write": isinstance(hook, BatchWritable),
    }


def capability(source: object, dest: object) -> str:
    """Which transfers the two hooks can do, without picking one winner."""
    file_ok = isinstance(dest, FileCopyable)
    record_ok = isinstance(source, BatchReadable) and isinstance(dest, BatchWritable)
    if file_ok and record_ok:
        return "file-and-record"
    if file_ok:
        return "file"
    if record_ok:
        return "record"
    return "neither"


def run_real_operators(hook: FakeS3Hook) -> tuple[str, str]:
    """The same object can be a file destination or a record endpoint.

    ``GenericFileTransfer`` checks ``FileCopyable``. ``GenericRecordTransfer``
    checks ``BatchReadable`` and ``BatchWritable``. Neither call goes through
    ``singledispatch``.
    """
    copied = GenericFileTransfer(destination_hook=hook, copy_params={}, collect_lineage=False).execute()
    written = GenericRecordTransfer(
        source_hook=hook,
        destination_hook=hook,
        collect_lineage=False,
    ).execute()
    return copied, written


def dispatch_on_source(src: FakeS3Hook) -> tuple[str, str]:
    """One registration serves every destination type."""
    return by_source(src, FakeGCSHook()), by_source(src, FakeS3Hook())


def dispatch_on_method(src: FakeS3Hook) -> tuple[str, str]:
    chooser = Chooser()
    return chooser.strategy(src, FakeGCSHook()), chooser.strategy(src, FakeS3Hook())


def pair_rows() -> tuple[dict[str, str], dict[str, str]]:
    policy = load_pair_policy()
    return policy[("s3", "s3")], policy[("s3", "gcs")]


def report() -> str:
    s3s3, s3gcs = pair_rows()
    source_gcs, source_s3 = dispatch_on_source(FakeS3Hook())
    method_gcs, method_s3 = dispatch_on_method(FakeS3Hook())
    try:
        both = by_either_protocol(FakeS3Hook())
    except RuntimeError as exc:
        both = f"{type(exc).__name__}: {exc}"
    lines = [
        f"protocol OnlyCopy={by_protocol(OnlyCopy())} FakeGCSHook={by_protocol(FakeGCSHook())}",
        f"two protocols on FakeS3Hook={both}",
        f"workarounds {ambiguity_workarounds()}",
        f"isinstance FakeS3Hook={protocols_of(FakeS3Hook())}",
        f"capability S3->S3={capability(FakeS3Hook(), FakeS3Hook())} S3->GCS={capability(FakeS3Hook(), FakeGCSHook())}",
        f"operators {run_real_operators(FakeS3Hook())}",
        f"singledispatch source S3->GCS={source_gcs} S3->S3={source_s3}",
        f"singledispatchmethod S3->GCS={method_gcs} S3->S3={method_s3}",
        (
            "PAIR_POLICY s3->s3 "
            f"marker={s3s3['marker_policy']} layout={s3s3['path_layout']}; "
            "s3->gcs "
            f"marker={s3gcs['marker_policy']} layout={s3gcs['path_layout']}"
        ),
    ]
    return "\n".join(lines)


if __name__ == "__main__":
    print(report())
