"""Behaviour every AIP-132 storage backend has to share.

Subclass :class:`StorageContract` and provide three fixtures:

* ``pair`` — every ordered pair this backend should copy, including same-store
* ``same_pair`` — pairs whose two ends share a protocol and connection id
* ``cross_pair`` — pairs whose ends do not

The tests call :func:`aip132.path_ops.copy_path`. One test also runs
``PrefixFileTransferOperator`` and checks it returns the same keys, which is
the whole of the operator's job.
"""

from __future__ import annotations

import uuid
from datetime import datetime

import pytest

from airflow.providers.common.io.operators.file_transfer import (
    FileTransferOperator as UpstreamFileTransferOperator,
)
from airflow.sdk import DAG, ObjectStoragePath

from aip132.file_transfer import PrefixFileTransferOperator
from aip132.path_ops import _fs_prefix, copy_path, list_entries, relative_key, resolve_storage_path
from tests.conformance.harness import Root, child_uri, relatives


class StorageContract:
    """Prefix-copy behaviour. Not collected on its own (``__test__`` is false)."""

    __test__ = False

    def test_trailing_slash_missing_prefix_raises(self, pair) -> None:
        """A source URI that ends with / is a prefix, and a missing one is an error."""
        missing_src = pair.src.uri.rstrip("/") + "-missing/"
        with pytest.raises(FileNotFoundError, match="Source prefix .* does not exist"):
            copy_path(
                missing_src,
                pair.dst.uri,
                source_conn_id=pair.src.conn_id,
                dest_conn_id=pair.dst.conn_id,
                overwrite=True,
            )

    def test_single_file_matches_upstream(self, pair) -> None:
        pair.src.write("one.txt", b"payload")
        src_file = child_uri(pair.src, "one.txt")
        upstream_dst = child_uri(pair.dst, "upstream.txt")
        path_dst = child_uri(pair.dst, "path.txt")
        upstream = _execute_upstream(pair, src_file, upstream_dst, overwrite=False)
        copied = _copy_files(pair.src, pair.dst, src_file, path_dst, overwrite=False)
        assert upstream is None
        assert copied is None
        assert pair.dst.read("upstream.txt") == b"payload"
        assert pair.dst.read("path.txt") == b"payload"
        shared = child_uri(pair.dst, "shared.txt")
        assert _execute_upstream(pair, src_file, shared, overwrite=True) is None
        try:
            _execute_upstream(pair, src_file, shared, overwrite=False)
        except ValueError as upstream_err:
            upstream_message = str(upstream_err)
        else:
            raise AssertionError("upstream overwrite=False did not raise")
        try:
            _copy_files(pair.src, pair.dst, src_file, shared, overwrite=False)
        except ValueError as path_err:
            assert str(path_err) == upstream_message
        else:
            raise AssertionError("copy_path overwrite=False did not raise")

    def test_single_file_failed_overwrite_keeps_previous_object(self, pair, monkeypatch) -> None:
        """A failed single-file copy must leave the destination file as it was.

        Failures are injected the way real backends fail: a same-store copy
        on ``file`` / ``memory`` writes part of its target and then raises (a
        local copy is not atomic); a same-store copy on an object store raises
        without touching the key (a server-side copy is atomic); a cross-store
        copy loses its source stream after the first chunk.
        """
        from airflow.sdk import ObjectStoragePath

        pair.src.write("one.txt", b"abcdefghijklmnopqrstuvwxyz" * 400)
        pair.dst.write("one.txt", b"previous")
        src_file = child_uri(pair.src, "one.txt")
        dst_file = child_uri(pair.dst, "one.txt")
        src_path = resolve_storage_path(src_file, pair.src.conn_id)
        dst_path = resolve_storage_path(dst_file, pair.dst.conn_id)

        if src_path.samestore(dst_path):

            def fail_copy(self, dest, recursive=False, **kwargs):
                if (dest.protocol or "file") in {"file", "local", "memory"}:
                    with dest.open("wb") as target:
                        target.write(b"partial")
                raise RuntimeError("simulated mid-copy failure")

            monkeypatch.setattr(ObjectStoragePath, "copy", fail_copy)
        else:
            fs_type = type(src_path.fs)
            real_open = fs_type.open

            class _FailAfterFirstRead:
                def __init__(self, inner) -> None:
                    self._inner = inner
                    self._reads = 0

                def read(self, size=-1):
                    self._reads += 1
                    if self._reads > 1:
                        raise RuntimeError("simulated mid-copy failure")
                    return self._inner.read(32)

                def __enter__(self):
                    return self

                def __exit__(self, *exc):
                    self._inner.close()
                    return False

                def __getattr__(self, name):
                    return getattr(self._inner, name)

            def failing_open(self, path, mode="rb", *args, **kwargs):
                handle = real_open(self, path, mode, *args, **kwargs)
                if "r" in mode and str(path).rstrip("/").endswith("one.txt"):
                    return _FailAfterFirstRead(handle)
                return handle

            monkeypatch.setattr(fs_type, "open", failing_open)
        with pytest.raises(RuntimeError, match="simulated mid-copy failure"):
            _copy_files(pair.src, pair.dst, src_file, dst_file, overwrite=True, chunk_size=32)
        monkeypatch.undo()
        pair.dst.refresh()
        assert pair.dst.read("one.txt") == b"previous"

    def test_single_file_into_directory_writes_upstream_key(self, pair) -> None:
        """An existing directory destination gets the key upstream would write."""
        pair.src.write("one.txt", b"payload")
        src_file = child_uri(pair.src, "one.txt")
        upstream_root = pair.dst.sibling()
        for root in (pair.dst, upstream_root):
            root.write("into/keep.txt", b"keep")
            root.refresh()
        _execute_upstream(pair, src_file, child_uri(upstream_root, "into"), overwrite=True)
        assert _copy_files(pair.src, pair.dst, src_file, child_uri(pair.dst, "into"), overwrite=True) is None
        pair.dst.refresh()
        upstream_root.refresh()
        upstream_keys = _listed_files(upstream_root)
        assert len(upstream_keys) == 2, upstream_keys
        assert _listed_files(pair.dst) == upstream_keys

    def test_prefix_copy_returns_keys_and_bytes(self, pair) -> None:
        _seed_files(pair.src)
        copied = _copy(pair.src, pair.dst, overwrite=True)
        assert relatives(pair.dst, copied) == [
            "a.txt",
            "empty.txt",
            "nested/b.txt",
            "nested/c.json",
            "note.json",
            "skip.bin",
        ]
        assert copied == sorted(copied)
        assert pair.dst.read("a.txt") == b"alpha"
        assert pair.dst.read("nested/b.txt") == b"beta"
        assert pair.dst.read("empty.txt") == b""
        assert not any(key.endswith("/") for key in copied)

    def test_match_glob_filters(self, pair) -> None:
        _seed_files(pair.src)
        copied = _copy(pair.src, pair.dst, overwrite=True, match_glob="*.json")
        assert relatives(pair.dst, copied) == ["nested/c.json", "note.json"]
        nested_dst = pair.dst.sibling()
        nested = _copy(pair.src, nested_dst, overwrite=True, match_glob="nested/*")
        assert relatives(nested_dst, nested) == ["nested/b.txt", "nested/c.json"]

    def test_overwrite_false_skips_existing_keys(self, pair) -> None:
        pair.src.write("a.txt", b"first")
        pair.src.write("b.txt", b"second")
        first = _copy(pair.src, pair.dst, overwrite=True)
        assert relatives(pair.dst, first) == ["a.txt", "b.txt"]
        pair.src.write("a.txt", b"changed")
        pair.src.write("c.txt", b"third")
        pair.dst.write("a.txt", b"STALE")
        skipped = _copy(pair.src, pair.dst, overwrite=False)
        assert relatives(pair.dst, skipped) == ["c.txt"]
        assert pair.dst.read("a.txt") == b"STALE"
        assert pair.dst.read("b.txt") == b"second"
        assert pair.dst.read("c.txt") == b"third"
        replaced = _copy(pair.src, pair.dst, overwrite=True)
        assert "a.txt" in relatives(pair.dst, replaced)
        assert pair.dst.read("a.txt") == b"changed"

    def test_flatten_collision_raises_before_copying(self, pair) -> None:
        pair.src.write("left/a.txt", b"left")
        pair.src.write("right/a.txt", b"right")
        with pytest.raises(ValueError, match="same destination"):
            _copy(pair.src, pair.dst, overwrite=False, keep_structure=False)
        with pytest.raises(Exception):
            pair.dst.read("a.txt")
        with pytest.raises(ValueError, match="same destination"):
            _copy(pair.src, pair.dst, overwrite=True, keep_structure=False)
        with pytest.raises(Exception):
            pair.dst.read("a.txt")


    def test_keep_structure(self, pair) -> None:
        pair.src.write("a.txt", b"alpha")
        pair.src.write("nested/b.txt", b"beta")
        flat_dst = pair.dst.sibling()
        kept = _copy(pair.src, pair.dst, overwrite=True, keep_structure=True)
        flat = _copy(pair.src, flat_dst, overwrite=True, keep_structure=False)
        assert relatives(pair.dst, kept) == ["a.txt", "nested/b.txt"]
        assert relatives(flat_dst, flat) == ["a.txt", "b.txt"]
        assert pair.dst.read("nested/b.txt") == b"beta"
        assert flat_dst.read("b.txt") == b"beta"

    def test_folder_markers_skip_copies_zero_byte_file(self, pair) -> None:
        _seed_with_marker(pair.src)
        copied = _copy(pair.src, pair.dst, overwrite=True, folder_markers="skip")
        rels = relatives(pair.dst, copied)
        assert "a.txt" in rels
        assert "empty.txt" in rels
        assert "nested/b.txt" in rels
        assert "nested" not in rels
        assert "nested/" not in rels
        assert pair.dst.read("empty.txt") == b""
        assert not any(key.endswith("/") for key in copied)

    def test_folder_markers_copy(self, pair) -> None:
        _seed_with_marker(pair.src)
        copied = _copy(pair.src, pair.dst, overwrite=True, folder_markers="copy")
        rels = relatives(pair.dst, copied)
        assert "a.txt" in rels
        assert "empty.txt" in rels
        assert "nested/b.txt" in rels
        assert pair.dst.read("empty.txt") == b""
        assert pair.dst.read("a.txt") == b"alpha"
        marker_rels = [rel for rel in rels if rel.rstrip("/") == "nested"]
        if pair.src.object_markers:
            assert marker_rels == ["nested/"]
            assert pair.dst.read("nested/") == b""
        else:
            # A local directory is not an object key, so it is not copied.
            assert marker_rels == []
            assert not any(rel.endswith("/") for rel in rels)

    def test_folder_markers_copy_skips_implicit_directories(self, pair) -> None:
        """folder_markers=copy must not materialize implicit prefixes as objects."""
        pair.src.write("a.txt", b"alpha")
        pair.src.write("sub/b.txt", b"beta")
        copied = _copy(pair.src, pair.dst, overwrite=True, folder_markers="copy")
        rels = relatives(pair.dst, copied)
        assert "a.txt" in rels
        assert "sub/b.txt" in rels
        assert "sub" not in rels
        assert "sub/" not in rels
        assert not any(rel.rstrip("/") == "sub" for rel in rels)


    def test_returned_keys_match_destination_listing(self, pair) -> None:
        pair.src.write("a.txt", b"alpha")
        pair.src.write("nested/b.txt", b"beta")
        pair.src.write("empty.txt", b"")
        copied = _copy(pair.src, pair.dst, overwrite=True, folder_markers="skip")
        rels = relatives(pair.dst, copied)
        assert rels == ["a.txt", "empty.txt", "nested/b.txt"]
        pair.dst.refresh()
        assert _listed_files(pair.dst) == rels
        assert pair.dst.read("empty.txt") == b""

    def test_operator_matches_copy_path(self, pair) -> None:
        pair.src.write("a.txt", b"alpha")
        pair.src.write("nested/b.txt", b"beta")
        via_helper = _copy(pair.src, pair.dst, overwrite=True, folder_markers="skip")
        other = pair.dst.sibling()
        via_operator = _execute(pair.src, other, overwrite=True, folder_markers="skip")
        assert relatives(pair.dst, via_helper) == relatives(other, via_operator)
        assert pair.dst.read("nested/b.txt") == other.read("nested/b.txt") == b"beta"

    def test_same_store_uses_object_storage_copy(self, same_pair, monkeypatch) -> None:
        same_pair.src.write("a.txt", b"alpha")
        same_pair.src.write("b.txt", b"beta")
        calls: list[str] = []
        real = ObjectStoragePath.copy

        def spy(self, dest, recursive=False, **kwargs):
            calls.append(str(self))
            return real(self, dest, recursive=recursive, **kwargs)

        monkeypatch.setattr(ObjectStoragePath, "copy", spy)
        copied = _copy(same_pair.src, same_pair.dst, overwrite=True)
        assert relatives(same_pair.dst, copied) == ["a.txt", "b.txt"]
        assert len(calls) == 2
        assert same_pair.dst.read("a.txt") == b"alpha"

    def test_interrupted_copy_retry_writes_full_object(self, pair, monkeypatch) -> None:
        """A mid-copy failure must not leave a truncated object that retry skips."""
        from airflow.sdk import ObjectStoragePath

        from aip132 import path_ops

        payload = b"abcdefghijklmnopqrstuvwxyz" * 400
        pair.src.write("big.bin", payload)

        def fail_copyfileobj(reader, writer, length=None):
            chunk = reader.read(length or 1024)
            if chunk:
                writer.write(chunk)
            raise RuntimeError("simulated mid-copy failure")

        def fail_copy(self, dest, recursive=False, **kwargs):
            with self.open("rb") as source, dest.open("wb") as target:
                target.write(source.read(32))
            raise RuntimeError("simulated mid-copy failure")

        monkeypatch.setattr(path_ops.shutil, "copyfileobj", fail_copyfileobj)
        monkeypatch.setattr(ObjectStoragePath, "copy", fail_copy)
        with pytest.raises(RuntimeError, match="simulated mid-copy failure"):
            _copy(pair.src, pair.dst, overwrite=True, chunk_size=32)
        monkeypatch.undo()

        copied = _copy(pair.src, pair.dst, overwrite=False, chunk_size=32)
        assert "big.bin" in relatives(pair.dst, copied)
        assert pair.dst.read("big.bin") == payload


    def test_failed_overwrite_keeps_previous_object(self, pair, monkeypatch) -> None:
        """overwrite=True must not lose the destination object when the copy fails."""
        from airflow.sdk import ObjectStoragePath

        from aip132 import path_ops

        payload = b"abcdefghijklmnopqrstuvwxyz" * 400
        pair.src.write("big.bin", payload)
        pair.dst.write("big.bin", b"previous")

        def fail_copyfileobj(reader, writer, length=None):
            chunk = reader.read(length or 1024)
            if chunk:
                writer.write(chunk)
            raise RuntimeError("simulated mid-copy failure")

        def fail_copy(self, dest, recursive=False, **kwargs):
            raise RuntimeError("simulated mid-copy failure")

        monkeypatch.setattr(path_ops.shutil, "copyfileobj", fail_copyfileobj)
        monkeypatch.setattr(ObjectStoragePath, "copy", fail_copy)
        with pytest.raises(RuntimeError, match="simulated mid-copy failure"):
            _copy(pair.src, pair.dst, overwrite=True, chunk_size=32)
        monkeypatch.undo()
        pair.dst.refresh()
        assert pair.dst.read("big.bin") == b"previous"

    def test_cross_store_streams(self, cross_pair, monkeypatch) -> None:
        cross_pair.src.write("a.txt", b"abcdefghijklmnopqrstuvwxyz")
        calls: list[str] = []
        real = ObjectStoragePath.copy

        def spy(self, dest, recursive=False, **kwargs):
            calls.append("copy")
            return real(self, dest, recursive=recursive, **kwargs)

        monkeypatch.setattr(ObjectStoragePath, "copy", spy)
        copied = _copy(cross_pair.src, cross_pair.dst, overwrite=True, chunk_size=4)
        assert calls == []
        assert relatives(cross_pair.dst, copied) == ["a.txt"]
        assert cross_pair.dst.read("a.txt") == b"abcdefghijklmnopqrstuvwxyz"


def _seed_files(src: Root) -> None:
    src.write("a.txt", b"alpha")
    src.write("nested/b.txt", b"beta")
    src.write("empty.txt", b"")
    src.write("note.json", b'{"id":1}')
    src.write("nested/c.json", b'{"id":2}')
    src.write("skip.bin", b"nope")


def _seed_with_marker(src: Root) -> None:
    src.write("a.txt", b"alpha")
    src.write("nested/b.txt", b"beta")
    src.write("empty.txt", b"")
    src.write_marker("nested")


def _copy(src: Root, dst: Root, **kwargs):
    dst.refresh()
    src.refresh()
    return copy_path(
        src.uri,
        dst.uri,
        source_conn_id=src.conn_id,
        dest_conn_id=dst.conn_id,
        **kwargs,
    )


def _copy_files(src: Root, dst: Root, src_uri: str, dst_uri: str, **kwargs):
    return copy_path(
        src_uri,
        dst_uri,
        source_conn_id=src.conn_id,
        dest_conn_id=dst.conn_id,
        **kwargs,
    )


def _execute(src: Root, dst: Root, **kwargs):
    dag_id = "aip132_contract_" + uuid.uuid4().hex[:12]
    with DAG(dag_id=dag_id, schedule=None, start_date=datetime(2026, 1, 1), catchup=False):
        operator = PrefixFileTransferOperator(
            task_id="copy",
            src=src.uri,
            dst=dst.uri,
            source_conn_id=src.conn_id,
            dest_conn_id=dst.conn_id,
            **kwargs,
        )
    return operator.execute({})


def _execute_upstream(pair, src_uri: str, dst_uri: str, **kwargs):
    dag_id = "aip132_upstream_" + uuid.uuid4().hex[:12]
    with DAG(dag_id=dag_id, schedule=None, start_date=datetime(2026, 1, 1), catchup=False):
        operator = UpstreamFileTransferOperator(
            task_id="copy",
            src=src_uri,
            dst=dst_uri,
            source_conn_id=pair.src.conn_id,
            dest_conn_id=pair.dst.conn_id,
            **kwargs,
        )
    return operator.execute({})


def _listed_files(root: Root) -> list[str]:
    path = resolve_storage_path(root.uri, root.conn_id)
    prefix = _fs_prefix(path.fs, path.path)
    found: list[str] = []
    for row in list_entries(path):
        if row["is_marker"]:
            continue
        rel = relative_key(str(row["name"]), prefix)
        if rel:
            found.append(rel)
    return sorted(found)
