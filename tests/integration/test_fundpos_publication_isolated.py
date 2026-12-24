"""Exercise the separate FundPos interpreter against a disposable local database."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile

import pytest

from test_nas_security_isolated import temporary_pg


@pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in PostgreSQL"
)
def test_fundpos_engine_reuse_and_publication_in_disposable_cluster(monkeypatch):
    root = Path(__file__).resolve().parents[2]
    engine = root / "packages/fundpos"
    default_python = engine / (
        ".venv/Scripts/python.exe" if sys.platform == "win32" else ".venv/bin/python"
    )
    python = Path(os.environ.get("FUNDPOS_TEST_PYTHON", default_python))
    assert python.exists(), "Install the isolated FundPos test interpreter first"
    with tempfile.TemporaryDirectory(prefix="alphahome-fundpos-") as folder:
        with temporary_pg(Path(folder) / "postgres", monkeypatch) as (_, url):
            result = subprocess.run(
                [
                    str(python),
                    "-B",
                    "-m",
                    "pytest",
                    "tests/test_publication_postgres.py",
                    "-q",
                    "--tb=short",
                    "-p",
                    "no:cacheprovider",
                ],
                cwd=engine,
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=120,
                env={
                    **os.environ,
                    "FUNDPOS_TEST_DATABASE_URL": url,
                    "PYTHONUTF8": "1",
                    "PYTHONPATH": str(engine / "src"),
                },
            )
            safe_output = (result.stdout + result.stderr).replace(
                url, "<test database>"
            )
            assert result.returncode == 0, safe_output
            assert "4 passed" in safe_output, safe_output
