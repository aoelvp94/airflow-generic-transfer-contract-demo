"""copy_path and PrefixFileTransferOperator against an SFTP server (sshfs).

The server is the ``sftp`` service in emulators/docker-compose.yml. It is not
chrooted, so an ``sftp://`` path is absolute on the server; the host part of
the URL is ignored because the filesystem is attached under a connection id.
"""

from __future__ import annotations

import logging
import os
import uuid
from datetime import datetime
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
os.environ.setdefault("AIRFLOW_HOME", str(_ROOT / ".airflow-aip132"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
os.environ.setdefault("AIRFLOW__LOGGING__LOGGING_LEVEL", "ERROR")

import pytest

pytest.importorskip("airflow.providers.common.io.operators.file_transfer")
pytest.importorskip("sshfs")

from airflow.sdk import DAG, ObjectStoragePath
from airflow.sdk.io import attach

from aip132 import path_ops
from aip132.file_transfer import PrefixFileTransferOperator
from aip132.path_ops import _attach_memory, copy_path
from generic_transfer.adapters.emulators import ensure_bucket, make_fs

pytestmark = [pytest.mark.integration, pytest.mark.aip132]

SFTP_CONN = "aip132_sftp"
S3_CONN = "aip132_s3"


@pytest.fixture(scope="module")
def sftp(require_sftp):
    from sshfs import SSHFileSystem

    logging.getLogger("asyncssh").setLevel(logging.WARNING)
    fs = SSHFileSystem(
        os.environ["SFTP_HOST"],
        port=int(os.environ["SFTP_PORT"]),
        username=os.environ["SFTP_USER"],
        password=os.environ["SFTP_PASSWORD"],
        known_hosts=None,
    )
    attach(protocol="sftp", conn_id=SFTP_CONN, fs=fs)
    return fs


@pytest.fixture(scope="module")
def s3(require_emulators):
    s3 = make_fs("s3", bucket="src-bucket")
    ensure_bucket(s3)
    attach(protocol="s3", conn_id=S3_CONN, fs=s3.fs)
    return s3.fs


@pytest.fixture
def root(sftp) -> str:
    """A fresh absolute directory on the server, without the protocol."""
    path = f"{os.environ['SFTP_ROOT']}/{uuid.uuid4().hex[:10]}"
    sftp.makedirs(path, exist_ok=True)
    yield path
    sftp.rm(path, recursive=True)


@pytest.fixture
def memory_src() -> str:
    _attach_memory(None)
    token = uuid.uuid4().hex[:10]
    fs = ObjectStoragePath(f"memory:///{token}/").fs
    fs.pipe_file(f"/{token}/pre/a.txt", b"a")
    fs.pipe_file(f"/{token}/pre/sub/b.txt", b"b")
    return f"memory:///{token}/pre/"


def _url(path: str) -> str:
    return f"sftp://sftp{path}"


def _files(sftp, path: str) -> list[str]:
    return sorted(name[len(path) + 1 :] for name in sftp.find(path, detail=False))


def _execute(src: str, dst: str, **kwargs):
    with DAG(dag_id="aip132_" + uuid.uuid4().hex[:12], schedule=None, start_date=datetime(2026, 1, 1)):
        operator = PrefixFileTransferOperator(task_id="copy", src=src, dst=dst, **kwargs)
    return operator.execute({})


def test_prefix_copy_creates_parent_directories(sftp, root, memory_src):
    dst = _url(f"{root}/a/b/dst/")
    copied = copy_path(memory_src, dst, dest_conn_id=SFTP_CONN)
    assert sorted(key.rsplit("/dst/", 1)[1] for key in copied) == ["a.txt", "sub/b.txt"]
    assert _files(sftp, root) == ["a/b/dst/a.txt", "a/b/dst/sub/b.txt"]
    assert sftp.cat_file(f"{root}/a/b/dst/sub/b.txt") == b"b"


def test_overwrite_false_skips_and_true_replaces(sftp, root, memory_src):
    dst = _url(f"{root}/dst/")
    copy_path(memory_src, dst, dest_conn_id=SFTP_CONN)
    ObjectStoragePath(memory_src).fs.pipe_file(ObjectStoragePath(memory_src + "a.txt").path, b"a2")
    assert copy_path(memory_src, dst, dest_conn_id=SFTP_CONN) == []
    assert sftp.cat_file(f"{root}/dst/a.txt") == b"a"
    copied = copy_path(memory_src, dst, dest_conn_id=SFTP_CONN, overwrite=True)
    assert len(copied) == 2
    assert sftp.cat_file(f"{root}/dst/a.txt") == b"a2"


def test_s3_to_sftp_and_back_through_the_operator(sftp, s3, root):
    token = uuid.uuid4().hex[:10]
    s3.pipe_file(f"src-bucket/{token}/x.csv", b"x")
    s3.pipe_file(f"src-bucket/{token}/deep/y.csv", b"y")
    out = _execute(f"s3://src-bucket/{token}/", _url(f"{root}/in/"), source_conn_id=S3_CONN, dest_conn_id=SFTP_CONN)
    assert sorted(key.rsplit("/in/", 1)[1] for key in out) == ["deep/y.csv", "x.csv"]
    back = _execute(
        _url(f"{root}/in/"), f"s3://src-bucket/{token}-back/", source_conn_id=SFTP_CONN, dest_conn_id=S3_CONN
    )
    # Destination keys are returned without the bucket, as on every store.
    assert sorted(back) == [f"{token}-back/deep/y.csv", f"{token}-back/x.csv"]
    assert s3.cat_file(f"src-bucket/{token}-back/deep/y.csv") == b"y"


def test_same_server_copy(sftp, root, memory_src):
    copy_path(memory_src, _url(f"{root}/one/"), dest_conn_id=SFTP_CONN)
    copied = copy_path(_url(f"{root}/one/"), _url(f"{root}/two/"), source_conn_id=SFTP_CONN, dest_conn_id=SFTP_CONN)
    assert len(copied) == 2
    assert sftp.cat_file(f"{root}/two/sub/b.txt") == b"b"


def test_missing_source_prefix_raises(root):
    with pytest.raises(FileNotFoundError, match="does not exist"):
        copy_path(_url(f"{root}/nope/"), "memory:///x/", source_conn_id=SFTP_CONN)


def test_key_with_dot_dot_is_refused_and_nothing_is_written(sftp, root, memory_src):
    ObjectStoragePath(memory_src).fs.pipe_file(ObjectStoragePath(memory_src).path + "/../../evil.txt", b"evil")
    with pytest.raises(ValueError, match="could resolve outside"):
        copy_path(memory_src, _url(f"{root}/a/dst/"), dest_conn_id=SFTP_CONN)
    assert _files(sftp, root) == []


def test_without_the_check_the_key_lands_outside_the_destination(sftp, root, memory_src, monkeypatch):
    """Documents why the check exists: the SFTP server resolves ``..``."""
    ObjectStoragePath(memory_src).fs.pipe_file(ObjectStoragePath(memory_src).path + "/../../evil.txt", b"evil")
    monkeypatch.setattr(path_ops, "_raise_if_escapes", lambda *args, **kwargs: None)
    copy_path(memory_src, _url(f"{root}/a/dst/"), dest_conn_id=SFTP_CONN)
    assert "evil.txt" in _files(sftp, root)


def test_single_file_key_with_dot_dot_is_refused(sftp, root):
    """Remote to remote into an existing directory writes ``dst/<source key>``."""
    _attach_memory(None)
    token = uuid.uuid4().hex[:10]
    ObjectStoragePath(f"memory:///{token}/").fs.pipe_file(f"/{token}/a/../../evil.txt", b"evil")
    sftp.makedirs(f"{root}/x/dst", exist_ok=True)
    with pytest.raises(ValueError, match="could resolve outside"):
        _execute(f"memory:///{token}/a/../../evil.txt", _url(f"{root}/x/dst/"), dest_conn_id=SFTP_CONN)
    assert _files(sftp, root) == []


def test_single_file_into_an_existing_directory(sftp, root):
    _attach_memory(None)
    token = uuid.uuid4().hex[:10]
    ObjectStoragePath(f"memory:///{token}/").fs.pipe_file(f"/{token}/a/one.txt", b"1")
    sftp.makedirs(f"{root}/dst", exist_ok=True)
    assert _execute(f"memory:///{token}/a/one.txt", _url(f"{root}/dst/"), dest_conn_id=SFTP_CONN) is None
    assert _files(sftp, root) == ["dst/a/one.txt"]


def test_failed_copy_keeps_the_previous_file(sftp, root, memory_src, monkeypatch):
    dst = _url(f"{root}/dst/")
    copy_path(memory_src, dst, dest_conn_id=SFTP_CONN)

    def fail(reader, writer, chunk_size):
        writer.write(b"partial")
        raise OSError("stream broke")

    monkeypatch.setattr(path_ops, "_copy_stream", fail)
    with pytest.raises(OSError, match="stream broke"):
        copy_path(memory_src, dst, dest_conn_id=SFTP_CONN, overwrite=True)
    assert sftp.cat_file(f"{root}/dst/a.txt") == b"a"
    # No temp sibling is left behind.
    assert _files(sftp, root) == ["dst/a.txt", "dst/sub/b.txt"]
