"""Provider-neutral prefix copy for AIP-132 phase 1.

These functions are the contract. They are written to sit on
``ObjectStoragePath`` or in the ``common.io`` helpers that path calls, so a
``@task`` can copy a prefix without importing an operator. ``FileTransferOperator``
only forwards arguments here.

Same-store copies go through ``ObjectStoragePath.copy`` (``fs.copy``).
Cross-store copies stream with ``shutil.copyfileobj``, the same loop as
``ObjectStoragePath._cp_file``. A planned destination is already the object
key, so this does not call ``_cp_file``: that method stats ``is_dir`` and, when
the key looks like a directory, appends the source key.

.. code-block:: python

    from airflow.sdk import task
    from aip132.path_ops import copy_path

    @task
    def copy_sales(src: str, dst: str) -> list[str] | None:
        return copy_path(src, dst, source_conn_id="aws", dest_conn_id="gcp")
"""

from __future__ import annotations

import fnmatch
import os
import shutil
import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from airflow.sdk import ObjectStoragePath

#: Cross-store streaming reads and writes this many bytes at a time.
DEFAULT_CHUNK_SIZE = 1024 * 1024

_MARKER_SKIP = "skip"
_MARKER_COPY = "copy"
FOLDER_MARKER_POLICIES = (_MARKER_SKIP, _MARKER_COPY)
# Local directories are not object keys. Object-store rows typed as
# directories still are (the zero-byte marker), so they stay copyable.
# Filesystems with real directories that open a write target in place and
# truncate it. sftp/ssh (sshfs) behave like a local disk here: no implicit
# parent directories, and a failed write leaves a truncated file.
_FILE_PROTOCOLS = {"file", "local", "memory", "sftp", "ssh"}
# memory:// creates parents on write; the others need them made first.
_NEEDS_PARENT_DIRS = {"file", "local", "sftp", "ssh"}
_DIRECTORY_TYPES = {"directory", "dir"}
# adlfs strips the trailing slash from a blob name, so a marker blob
# ``nested/`` is listed as ``nested`` (type ``file``, size 0). The slash is
# part of the Azure blob name and is put back before the copy.
_SLASH_STRIPPING_PROTOCOLS = {"abfs", "abfss", "az", "adl"}


@dataclass(frozen=True)
class PlannedCopy:
    """One object selected for copy."""

    source: ObjectStoragePath
    destination: ObjectStoragePath
    is_marker: bool
    # Relative destination key, including a trailing slash the listing stored.
    # ``ObjectStoragePath`` drops that slash, so the copy keeps it here.
    relative: str = ""


def _attach_memory(conn_id: str | None) -> None:
    """Register fsspec's ``memory`` filesystem for ``ObjectStoragePath``.

    Airflow registers ``file`` itself. ``memory://`` is a test backend and is
    attached on first use. ``attach`` keeps the first registration, so this
    must run before ``.fs`` is touched for that connection id.
    """
    import fsspec
    from airflow.sdk.io import attach

    attach(protocol="memory", conn_id=conn_id, fs=fsspec.filesystem("memory"))


def resolve_storage_path(path: str | ObjectStoragePath, conn_id: str | None) -> ObjectStoragePath:
    """Return an ``ObjectStoragePath``, attaching ``memory://`` when needed."""
    if isinstance(path, str):
        scheme = path.split("://", 1)[0] if "://" in path else "file"
        if scheme == "memory":
            _attach_memory(conn_id)
        return ObjectStoragePath(path, conn_id=conn_id)
    if getattr(path, "protocol", None) == "memory":
        _attach_memory(path.conn_id)
    return path


def same_store(src: ObjectStoragePath, dst: ObjectStoragePath) -> bool:
    """True when ``ObjectStoragePath.copy`` stays inside one filesystem.

    Same protocol and same connection id. That is the path ``copy`` implements
    with ``fs.copy`` (server-side for object stores that support it).
    """
    return bool(src.samestore(dst))


def _fs_prefix(fs: Any, path: str) -> str:
    raw = path
    strip = getattr(fs, "_strip_protocol", None)
    if callable(strip):
        try:
            raw = strip(path)
        except Exception:
            raw = path
    return str(raw).rstrip("/")


def _find_once(fs: Any, prefix: str, *, withdirs: bool) -> Any:
    """One ``find``.

    Object stores are listed with ``withdirs=False``: only real objects,
    including zero-byte marker keys. ``withdirs=True`` adds a synthetic
    directory row for every prefix, and on adlfs that row is identical to
    the row for a real marker blob, so the two cannot be told apart.
    ``file`` and ``memory`` keep ``withdirs=True``; their directories are
    not objects and are filtered out by the plan.
    """
    if not withdirs:
        return fs.find(prefix, detail=True)
    try:
        return fs.find(prefix, detail=True, withdirs=True)
    except TypeError:
        return fs.find(prefix, detail=True)


def _lists_directories(path: Any) -> bool:
    return (getattr(path, "protocol", None) or "file") in _FILE_PROTOCOLS


def _coerce_find(found: Any) -> list[dict[str, Any]]:
    if isinstance(found, dict):
        rows: list[dict[str, Any]] = []
        for name, info in found.items():
            info = info or {}
            rows.append(
                {
                    "name": str(info.get("name") or name),
                    "size": info.get("size"),
                    "type": info.get("type") or "file",
                }
            )
        return rows
    return [{"name": str(name), "size": None, "type": "file"} for name in found]


def _size(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def classify_folder_markers(entries: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Mark folder markers using only the rows from one listing.

    A row is a marker when it is a directory, its name ends with ``/``, or it
    is empty (or of unknown size) and another listed name sits under it.
    A zero-byte object with no children is a real empty file and is kept.
    This function does not call ``info`` or any other per-key stat.
    """
    rows = sorted(entries, key=lambda entry: str(entry.get("name", "")))
    names = [str(entry.get("name", "")) for entry in rows]
    out: list[dict[str, Any]] = []
    for idx, entry in enumerate(rows):
        name = names[idx]
        size = _size(entry.get("size"))
        typ = str(entry.get("type") or "file")
        is_marker = typ in _DIRECTORY_TYPES or name.endswith("/")
        if not is_marker and (size is None or size == 0):
            child_prefix = name.rstrip("/") + "/"
            for other in names[idx + 1 :]:
                if not other.startswith(name.rstrip("/")):
                    break
                if other.startswith(child_prefix) and other.rstrip("/") != name.rstrip("/"):
                    is_marker = True
                    break
        out.append({"name": name, "size": size, "type": typ, "is_marker": is_marker})
    return out


def collapse_marker_aliases(entries: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """One row per marker object.

    ``find(..., withdirs=True)`` lists a folder marker twice: a synthetic
    directory (``nested``, type ``directory``) and the zero-byte object
    (``nested/``, type ``file``). Those are one key. The object name, the
    one that ends with ``/``, is kept.

    A lone ``type=directory`` row with no trailing slash and no companion
    slashed object is an implicit prefix invented by ``withdirs=True``,
    not a marker object, and is dropped. Rewriting it to ``nested/`` would
    materialize a key the source never had.

    :func:`list_entries` lists object stores without ``withdirs``, so these
    directory rows only come from ``file`` / ``memory`` listings or from
    callers that pass their own rows.

    adlfs lists a marker blob ``nested/`` as ``nested``, ``type=file``,
    size 0. That row is kept here, and :func:`plan_prefix_copy` puts the
    slash back. A non-marker is never rewritten.
    """
    kept: list[dict[str, Any]] = []
    markers: dict[str, list[dict[str, Any]]] = {}
    order: list[str] = []
    for entry in entries:
        row = dict(entry)
        if not row.get("is_marker"):
            kept.append(row)
            continue
        norm = str(row.get("name", "")).rstrip("/")
        if norm not in markers:
            markers[norm] = []
            order.append(norm)
        markers[norm].append(row)
    for norm in order:
        rows = markers[norm]
        slashed = [row for row in rows if str(row.get("name", "")).endswith("/")]
        if slashed:
            kept.append(slashed[0])
            continue
        row = rows[0]
        name = str(row.get("name", ""))
        typ = str(row.get("type") or "")
        if typ in _DIRECTORY_TYPES and not name.endswith("/"):
            # Implicit directory from find(withdirs=True). Not an object key.
            continue
        kept.append(row)
    return kept


def _is_under(name: str, prefix: str) -> bool:
    name_l = name.lstrip("/").rstrip("/")
    pref_l = prefix.lstrip("/").rstrip("/")
    if not pref_l:
        return True
    return name_l == pref_l or name.lstrip("/").startswith(pref_l + "/")


def relative_key(name: str, prefix: str) -> str:
    """Path of ``name`` relative to ``prefix``. Empty when ``name`` is the prefix."""
    name_l = name.lstrip("/")
    pref_l = prefix.lstrip("/").rstrip("/")
    if name_l.rstrip("/") == pref_l:
        return ""
    token = pref_l + "/"
    if pref_l and name_l.startswith(token):
        return name_l[len(token) :]
    return name_l


def list_entries(src: ObjectStoragePath) -> list[dict[str, Any]]:
    """List ``src`` with one ``find`` and classify folder markers.

    A missing prefix returns an empty list here; :func:`plan_prefix_copy`
    raises for it. ``info`` is not called.
    ``collapse_marker_aliases`` is left to :func:`plan_prefix_copy` so a caller
    can still see both rows a backend double-listed.
    """
    fs = src.fs
    prefix = _fs_prefix(fs, src.path)
    try:
        found = _find_once(fs, prefix, withdirs=_lists_directories(src))
    except FileNotFoundError:
        return []
    rows = [row for row in _coerce_find(found) if _is_under(str(row["name"]), prefix)]
    return classify_folder_markers(rows)


def _basename(key: str) -> str:
    slash = key.endswith("/")
    key = key.rstrip("/")
    base = key if "/" not in key else key.rsplit("/", 1)[-1]
    if slash and base:
        return base + "/"
    return base


def _glob_match(relative: str, match_glob: str | None) -> bool:
    if not match_glob:
        return True
    leaf = _basename(relative)
    return fnmatch.fnmatch(relative, match_glob) or fnmatch.fnmatch(leaf, match_glob)


def child_path(root: ObjectStoragePath, relative_key_text: str) -> ObjectStoragePath:
    """Join ``relative_key_text`` onto ``root``, keeping protocol and connection."""
    keep_slash = relative_key_text.endswith("/")
    joined: Any = root
    for part in relative_key_text.split("/"):
        if part:
            joined = joined / part
    if not isinstance(joined, ObjectStoragePath):
        joined = ObjectStoragePath(str(joined), conn_id=root.conn_id)
    if keep_slash and not str(joined).endswith("/"):
        joined = ObjectStoragePath(str(joined) + "/", conn_id=joined.conn_id or root.conn_id)
    return joined


def _forms(value: str) -> set[str]:
    if value is None or value == "":
        return set()
    trimmed = value.rstrip("/")
    bare = trimmed.lstrip("/")
    return {value, trimmed, bare, "/" + bare}


def list_destination_names(dst: ObjectStoragePath) -> set[str]:
    """Names already under ``dst``, from one listing. ``exists`` is not called."""
    fs = dst.fs
    prefix = _fs_prefix(fs, dst.path)
    try:
        found = _find_once(fs, prefix, withdirs=_lists_directories(dst))
    except FileNotFoundError:
        return set()
    if isinstance(found, dict):
        names: Iterable[Any] = found.keys()
    else:
        names = found
    forms: set[str] = set()
    for name in names:
        forms |= _forms(str(name))
    return forms


def _known(path: ObjectStoragePath, existing: set[str]) -> bool:
    return bool((_forms(path.path) | _forms(path.key)) & existing)


def _raise_if_escapes(relative: str, *, source: object, root: object) -> None:
    """Refuse a relative key with a ``.`` or ``..`` segment.

    :func:`child_path` joins each segment onto the destination. A ``file://``
    or ``sftp://`` filesystem resolves ``..`` there, so a source key such as
    ``pre/../../x`` would be written outside ``root``. Object stores keep the
    segment literally, but the key is refused on every protocol so the result
    does not depend on the destination. Upstream's ``S3ToSFTPOperator`` and
    ``S3ToFTPOperator`` refuse the same keys.
    """
    if any(part in {".", ".."} for part in relative.split("/")):
        raise ValueError(
            f"Refusing to copy {source}: key {relative!r} has a '.' or '..' "
            f"segment and could resolve outside {root}"
        )


def _layout_relative(relative: str, *, keep_structure: bool, marker: bool) -> str:
    """Destination relative key.

    ``keep_structure`` keeps ``relative`` unchanged, including a trailing
    slash on a folder marker, so the marker key is copied in the form the
    listing stored. Flattening uses the basename and keeps that slash when
    the source key had one. ``marker`` is accepted so callers can pass the
    flag; the slash is not rewritten from it.
    """
    del marker
    if keep_structure:
        return relative
    return _basename(relative)


# Protocols that name the same storage under another scheme.
_SAME_STORAGE = {"gcs": "gs", "s3a": "s3", "abfss": "abfs", "az": "abfs", "": "file", "local": "file", "ssh": "sftp"}


def _nested_destination(src: ObjectStoragePath, dst: ObjectStoragePath) -> str | None:
    """Key of ``dst`` relative to ``src`` when ``dst`` lies inside ``src``, else ``None``.

    The connection is not compared: two connections can reach the same bucket.
    Raises ``ValueError`` when ``src`` and ``dst`` are the same prefix.
    """
    src_protocol = src.protocol or "file"
    dst_protocol = dst.protocol or "file"
    if _SAME_STORAGE.get(src_protocol, src_protocol) != _SAME_STORAGE.get(dst_protocol, dst_protocol):
        return None
    src_prefix = _fs_prefix(src.fs, src.path).lstrip("/")
    dst_prefix = _fs_prefix(dst.fs, dst.path).lstrip("/")
    if src_prefix == dst_prefix:
        raise ValueError(f"Source and destination are the same prefix: {src}")
    if not src_prefix:
        return dst_prefix
    if dst_prefix.startswith(src_prefix + "/"):
        return dst_prefix[len(src_prefix) + 1 :]
    return None


def plan_prefix_copy(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    *,
    match_glob: str | None = None,
    keep_structure: bool = True,
    folder_markers: str = _MARKER_SKIP,
) -> list[PlannedCopy]:
    """Select objects under ``src``. Does not copy and does not stat each key.

    A ``src`` that does not exist raises ``FileNotFoundError``; one that exists
    and is empty gives an empty plan. When ``dst`` lies inside ``src`` on the
    same storage (``data/`` to ``data/backup/``), keys under ``dst`` are left
    out, so a re-run does not copy the earlier copy again.
    """
    if folder_markers not in FOLDER_MARKER_POLICIES:
        raise ValueError(f"folder_markers must be 'skip' or 'copy', got {folder_markers!r}")
    prefix = _fs_prefix(src.fs, src.path)
    protocol = src.protocol or "file"
    nested = _nested_destination(src, dst)
    listed = list_entries(src)
    # One ``exists`` call, only for an empty listing: a typo in ``src`` must not
    # look like an empty folder and report success.
    if not listed and not src.fs.exists(prefix):
        raise FileNotFoundError(f"Source prefix {src} does not exist")
    planned: list[PlannedCopy] = []
    for entry in collapse_marker_aliases(listed):
        rel = relative_key(str(entry["name"]), prefix)
        if not rel:
            continue
        is_marker = bool(entry["is_marker"])
        if (
            is_marker
            and protocol in _SLASH_STRIPPING_PROTOCOLS
            and entry["type"] not in _DIRECTORY_TYPES
            and not rel.endswith("/")
        ):
            # adlfs listed the marker blob ``rel/`` without its slash.
            rel += "/"
        if nested is not None and rel.lstrip("/").startswith(nested + "/"):
            continue
        if not _glob_match(rel, match_glob):
            continue
        if is_marker and folder_markers == _MARKER_SKIP:
            continue
        if (
            is_marker
            and folder_markers == _MARKER_COPY
            and entry["type"] in _DIRECTORY_TYPES
            and protocol in _FILE_PROTOCOLS
        ):
            # file:// and memory:// directories are not objects. Object-store
            # markers typed as directories are still copied (empty key).
            continue
        dest_rel = _layout_relative(rel, keep_structure=keep_structure, marker=is_marker)
        if not dest_rel:
            continue
        # Raised while planning, so nothing has been copied yet.
        _raise_if_escapes(dest_rel, source=entry["name"], root=dst)
        planned.append(
            PlannedCopy(
                source=child_path(src, rel),
                destination=child_path(dst, dest_rel),
                is_marker=is_marker,
                relative=dest_rel,
            )
        )
    planned.sort(key=lambda item: item.source.key)
    return planned


def _prepare_file_parent(dst: ObjectStoragePath) -> None:
    if (dst.protocol or "file") not in _NEEDS_PARENT_DIRS:
        return
    parent = dst.parent
    mkdir = getattr(parent, "mkdir", None)
    if callable(mkdir):
        mkdir(parents=True, exist_ok=True)


def _copy_stream(reader: Any, writer: Any, chunk_size: int) -> None:
    """Copy until EOF. Peak held here is one chunk.

    This is ``shutil.copyfileobj``, the loop inside ``ObjectStoragePath._cp_file``.
    """
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}")
    shutil.copyfileobj(reader, writer, length=chunk_size)


def _local_like(path: ObjectStoragePath) -> bool:
    """``file``, ``memory`` and ``sftp`` open a write target in place and truncate it."""
    return (path.protocol or "file") in _FILE_PROTOCOLS


def _temp_sibling(dst: ObjectStoragePath) -> ObjectStoragePath:
    """A hidden name next to ``dst`` for a write that is renamed into place."""
    return dst.parent / f".{dst.name or 'object'}.aip132-{uuid.uuid4().hex}.part"


def _remove_path(path: ObjectStoragePath, *, trailing_slash: bool = False) -> None:
    """Best-effort delete of one key this call wrote.

    Only ``path.path`` is used. It includes the bucket or container.
    ``path.key`` does not, and a filesystem would read its first segment
    as a bucket name.
    """
    target = str(path.path)
    if trailing_slash and target and not target.endswith("/"):
        target = target.rstrip("/") + "/"
    if not target:
        return
    fs = path.fs
    try:
        fs.rm_file(target)
    except FileNotFoundError:
        pass
    except Exception:
        pass
    invalidate = getattr(fs, "invalidate_cache", None)
    if callable(invalidate):
        try:
            invalidate()
        except Exception:
            pass


def _discard_writer(writer: Any) -> None:
    """Drop a write that failed, without committing it.

    fsspec's buffered files commit from ``close()``, and ``__exit__`` calls
    ``close()`` even when the block raised, so ``with dst.open("wb")`` would
    store the truncated bytes over the previous object. ``discard`` aborts
    the multipart or resumable upload where the backend has one. Marking the
    file closed stops ``__del__`` from committing it later. Nothing reaches
    the destination key, so a previous object is left as it was.

    ``ObjectStoragePath.open`` returns Airflow's ``_TrackingFileWrapper``.
    Setting ``closed`` on the wrapper does not reach the fsspec file inside,
    whose ``__del__`` would then commit, so the wrapper is unwrapped first.
    """
    seen = 0
    while hasattr(type(writer), "__getattr__") and "_obj" in vars(writer) and seen < 4:
        writer = vars(writer)["_obj"]
        seen += 1
    discard = getattr(writer, "discard", None)
    if callable(discard):
        try:
            discard()
        except Exception:
            pass
    try:
        writer.closed = True
    except Exception:
        pass


def _replace_from_temp(dst: ObjectStoragePath, write: Any) -> None:
    """Write through a temp sibling and rename it onto ``dst`` on success."""
    tmp = _temp_sibling(dst)
    try:
        write(tmp)
        dst.fs.mv(str(tmp.path), str(dst.path))
    except BaseException:
        _remove_path(tmp)
        raise


def stream_copy(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> None:
    """Stream ``src`` to ``dst`` in fixed-size chunks.

    A failed copy leaves ``dst`` as it was before the call: absent, or the
    previous object. On object stores the write is committed only after the
    last chunk and discarded on error. On ``file``, ``memory`` and ``sftp``, which
    truncate on open, the bytes go to a temp sibling that is renamed onto
    ``dst`` once complete. A retry with ``overwrite=False`` therefore never
    sees a truncated object.
    """
    _prepare_file_parent(dst)
    if _local_like(dst):

        def _write(target: ObjectStoragePath) -> None:
            with src.open("rb") as reader, target.open("wb") as writer:
                _copy_stream(reader, writer, chunk_size)

        _replace_from_temp(dst, _write)
        return
    with src.open("rb") as reader:
        writer = dst.open("wb")
        try:
            _copy_stream(reader, writer, chunk_size)
            writer.close()
        except BaseException:
            _discard_writer(writer)
            raise


def _write_empty_marker(dst: ObjectStoragePath, *, trailing_slash: bool) -> None:
    """Write a zero-byte marker.

    ``ObjectStoragePath`` drops a trailing slash, and on S3, GCS, and Azure
    that slash is part of the object key. ``trailing_slash`` is true when the
    listing stored one. A marker listed without a slash stays without one.
    """
    _prepare_file_parent(dst)
    target = str(dst.path)
    if trailing_slash and not target.endswith("/"):
        target = target.rstrip("/") + "/"
    # ``open`` on s3fs strips a trailing slash, so the marker key would be
    # stored without it. ``pipe`` writes the key it is given, slash included.
    pipe = getattr(dst.fs, "pipe", None)
    if trailing_slash and callable(pipe):
        pipe(target, b"")
        return
    with dst.fs.open(target, "wb") as handle:
        handle.write(b"")


def copy_object(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    marker: bool = False,
    trailing_slash: bool = False,
    dst_existed: bool | None = None,
) -> None:
    """Copy one object.

    Same-store copies go through ``ObjectStoragePath.copy`` (``fs.copy``).
    Cross-store copies stream. A folder marker is written as an empty object;
    there is no body to stream. ``trailing_slash`` puts back the slash
    ``ObjectStoragePath`` removed from a marker key.

    A failure never deletes an object that was at ``dst`` before the call.
    ``dst_existed`` is what the caller's destination listing said. When it
    is false, a key left behind by the failed write is removed. When it is
    true or unknown (``None``), nothing at ``dst`` is deleted.
    """
    created = dst_existed is False
    if marker:
        try:
            _write_empty_marker(dst, trailing_slash=trailing_slash)
        except Exception:
            if created:
                _remove_path(dst, trailing_slash=trailing_slash)
            raise
        return
    if not same_store(src, dst):
        stream_copy(src, dst, chunk_size=chunk_size)
        return
    _prepare_file_parent(dst)
    if _local_like(dst):
        _replace_from_temp(dst, src.copy)
        return
    # Server-side copy on an object store replaces the key atomically. A
    # key that is there after a failure was not there before only when this
    # call created it.
    try:
        src.copy(dst)
    except Exception:
        if created:
            _remove_path(dst)
        raise


def _source_uri_is_prefix(src: str | ObjectStoragePath) -> bool:
    """True when the caller-supplied URI still ends with ``/``.

    ``ObjectStoragePath`` drops a trailing slash, so this must run on the
    original argument as well as on the resolved path.
    """
    if isinstance(src, str):
        return src.endswith("/")
    key = getattr(src, "key", "") or ""
    return str(src).endswith("/") or key.endswith("/")


def _is_prefix(src: ObjectStoragePath, *, original: str | ObjectStoragePath | None = None) -> bool:
    """A trailing slash on the URI the caller passed is a prefix.

    ``ObjectStoragePath`` strips that slash, so ``original`` is checked
    first. Otherwise one directory stat on the source root decides, not
    one stat per key. An object-store key that is neither a directory nor
    written with a trailing slash is a single file.

    A prefix that does not exist is still a prefix, so the plan raises
    ``FileNotFoundError`` for it instead of copying it as a single file.
    """
    if original is not None and _source_uri_is_prefix(original):
        return True
    if _source_uri_is_prefix(src):
        return True
    try:
        return bool(src.is_dir())
    except (FileNotFoundError, OSError):
        return False


def _single_file_target(src: ObjectStoragePath, dst: ObjectStoragePath) -> ObjectStoragePath:
    """The key ``ObjectStoragePath.copy`` would write for one source file.

    Same rules as upstream, so the destination key does not change:
    same-store, ``file`` -> remote and remote -> ``file`` go through
    ``fs.copy`` / ``put`` / ``get``, which write ``dst/<name>`` when ``dst``
    is an existing directory. Remote -> remote goes through ``_cp_file``,
    which writes ``dst/<full source key>`` when ``dst`` is a bucket root
    or an existing directory.
    """
    fsspec_rules = src.samestore(dst) or src.protocol == "file" or dst.protocol == "file"
    if fsspec_rules:
        return dst / src.name if dst.is_dir() else dst
    if dst.key.endswith(dst.sep) or not dst.key:
        _raise_if_escapes(src.key, source=src, root=dst)
        dst.mkdir(exist_ok=True, parents=True)
        return dst / src.key
    if dst.is_dir():
        _raise_if_escapes(src.key, source=src, root=dst)
        return dst / src.key
    return dst


def copy_single_file(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    *,
    overwrite: bool,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> None:
    """Copy one object with ``FileTransferOperator.execute``'s rules.

    ``overwrite=False`` raises when ``dst`` is an existing file, the same
    check upstream makes. The destination key is the one
    ``ObjectStoragePath.copy`` would write (:func:`_single_file_target`).
    The bytes go through :func:`copy_object`, so a failed copy leaves the
    destination as it was: upstream's cross-store ``_cp_file`` and
    remote -> ``file`` ``get`` can leave a truncated file instead. The
    caller returns ``None``.
    """
    if not overwrite:
        if dst.exists() and dst.is_file():
            raise ValueError(f"Destination {dst} already exists")
    if not src.exists():
        raise FileNotFoundError(f"{src} does not exist")
    target = _single_file_target(src, dst)
    # When overwrite is false and dst itself is the target, the check above
    # established that nothing was there. Otherwise it is not known, and a
    # failure never deletes.
    dst_existed = False if (not overwrite and target is dst) else None
    copy_object(src, target, chunk_size=chunk_size, dst_existed=dst_existed)


def _duplicate_destination_keys(planned: Sequence[PlannedCopy]) -> list[str]:
    counts: dict[str, int] = {}
    for item in planned:
        counts[item.relative] = counts.get(item.relative, 0) + 1
    return sorted(key for key, count in counts.items() if count > 1)


def _raise_if_destination_collisions(planned: Sequence[PlannedCopy]) -> None:
    clashes = _duplicate_destination_keys(planned)
    if clashes:
        raise ValueError(
            "Multiple source keys map to the same destination key: " + ", ".join(clashes)
        )


def copy_prefix(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    *,
    match_glob: str | None = None,
    overwrite: bool = False,
    keep_structure: bool = True,
    folder_markers: str = _MARKER_SKIP,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    lineage: list[tuple[ObjectStoragePath, ObjectStoragePath]] | None = None,
) -> list[str]:
    """Copy the prefix ``src`` onto ``dst`` and return the destination keys.

    ``src`` and ``dst`` are already resolved paths. Keys already present are
    left unchanged when ``overwrite`` is false, and those keys are omitted
    from the returned list. ``keep_structure`` false flattens each object to
    its basename under ``dst``. If that mapping sends two source keys to the
    same destination key, a ``ValueError`` is raised before any object is
    copied. When ``lineage`` is a list, each copied
    ``(source, destination)`` pair is appended to it.
    """
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}")
    if folder_markers not in FOLDER_MARKER_POLICIES:
        raise ValueError(f"folder_markers must be 'skip' or 'copy', got {folder_markers!r}")
    planned = plan_prefix_copy(
        src,
        dst,
        match_glob=match_glob,
        keep_structure=keep_structure,
        folder_markers=folder_markers,
    )
    _raise_if_destination_collisions(planned)
    # One destination listing in both modes. ``overwrite=False`` skips the
    # keys it names. A failed copy deletes only keys it did not name.
    listed = list_destination_names(dst)
    existing = None if overwrite else set(listed)
    copied: list[tuple[str, ObjectStoragePath, ObjectStoragePath]] = []
    for item in planned:
        if existing is not None and _known(item.destination, existing):
            continue
        slash = bool(item.relative) and item.relative.endswith("/")
        copy_object(
            item.source,
            item.destination,
            chunk_size=chunk_size,
            marker=item.is_marker,
            trailing_slash=slash,
            dst_existed=_known(item.destination, listed),
        )
        key = item.destination.key
        # ``ObjectStoragePath.key`` drops the slash the listing stored.
        if slash and key and not key.endswith("/"):
            key = key + "/"
        copied.append((key, item.source, item.destination))
        if existing is not None:
            existing |= _forms(item.destination.path)
            existing |= _forms(item.destination.key)
    copied.sort(key=lambda row: row[0])
    if lineage is not None:
        lineage.extend((src, dst) for _, src, dst in copied)
    return [key for key, _, _ in copied]


def copy_path(
    src: str | ObjectStoragePath,
    dst: str | ObjectStoragePath,
    *,
    source_conn_id: str | None = None,
    dest_conn_id: str | None = None,
    match_glob: str | None = None,
    overwrite: bool = False,
    keep_structure: bool = True,
    folder_markers: str = _MARKER_SKIP,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    lineage: list[tuple[ObjectStoragePath, ObjectStoragePath]] | None = None,
) -> list[str] | None:
    """Copy ``src`` to ``dst``.

    A single file follows :func:`copy_single_file` and returns ``None``.
    A prefix follows :func:`copy_prefix` and returns the destination keys that
    were copied, sorted. A source string that ends with ``/`` is always a
    prefix, even when the path does not exist or ``ObjectStoragePath``
    later drops the slash; a missing prefix raises ``FileNotFoundError``. Strings
    are resolved with the connection ids. ``memory://`` is attached on first
    use. When ``AIP132_ATTACH_EMULATORS`` is ``1``, the local object-store
    emulators are attached before resolve.
    """
    if os.environ.get("AIP132_ATTACH_EMULATORS") == "1":
        from aip132.emulator_attach import attach_emulators

        attach_emulators(src, dst, source_conn_id, dest_conn_id)
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}")
    if folder_markers not in FOLDER_MARKER_POLICIES:
        raise ValueError(f"folder_markers must be 'skip' or 'copy', got {folder_markers!r}")
    src_path = resolve_storage_path(src, source_conn_id)
    dst_path = resolve_storage_path(dst, dest_conn_id)
    if not _is_prefix(src_path, original=src):
        copy_single_file(src_path, dst_path, overwrite=overwrite, chunk_size=chunk_size)
        if lineage is not None:
            lineage.append((src_path, dst_path))
        return None
    return copy_prefix(
        src_path,
        dst_path,
        match_glob=match_glob,
        overwrite=overwrite,
        keep_structure=keep_structure,
        folder_markers=folder_markers,
        chunk_size=chunk_size,
        lineage=lineage,
    )


# Names kept so existing imports and the example Dag's older snippets resolve.
list_prefix_once = list_entries
copy_files = copy_path
