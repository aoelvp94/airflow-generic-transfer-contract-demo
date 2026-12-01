from __future__ import annotations

import logging
import shutil
import subprocess
import uuid
from pathlib import Path

import pytest


@pytest.fixture(scope="module")
def postgres_pair():
    psycopg = pytest.importorskip("psycopg", reason="install the sql-bulk extra")
    if shutil.which("docker") is None:
        pytest.skip("Docker is absent")
    try:
        available = subprocess.run(
            ["docker", "info"], capture_output=True, timeout=15, check=False
        )
    except (OSError, subprocess.TimeoutExpired):
        pytest.skip("Docker daemon is unavailable")
    if available.returncode:
        pytest.skip("Docker daemon is unavailable")
    compose = Path(__file__).resolve().parents[2] / "experiments/sql_bulk/docker-compose.yml"
    command = ["docker", "compose", "-p", "sql-bulk-" + uuid.uuid4().hex[:10], "-f", str(compose)]
    try:
        subprocess.run(
            command + ["up", "-d", "--wait", "--wait-timeout", "120"],
            check=True, timeout=180,
        )

        class Hook:
            """Test hook: connection configuration stays outside the bulk adapter."""

            def __init__(self, service):
                address = subprocess.check_output(
                    command + ["port", service, "5432"], text=True, timeout=15
                ).strip()
                self.port = int(address.rsplit(":", 1)[1])
                self.connections = []

            def get_conn(self):
                conn = psycopg.connect(
                    host="127.0.0.1", port=self.port, user="bulk", password="bulk",
                    dbname="bulk", connect_timeout=10,
                )
                self.connections.append(conn)
                return conn

        yield Hook("source"), Hook("destination")
    finally:
        cleanup = subprocess.run(
            command + ["down", "-v", "--remove-orphans"], check=False, timeout=90
        )
        if cleanup.returncode:
            logging.getLogger(__name__).warning(
                "Postgres cleanup exited with code %s", cleanup.returncode
            )
