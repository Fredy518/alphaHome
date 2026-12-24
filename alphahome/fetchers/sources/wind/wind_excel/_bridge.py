"""Run one batch in a private Excel instance, returning only its saved workbook."""

import json
import os
import subprocess
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import BadZipFile

from openpyxl import load_workbook


class WindExcelError(RuntimeError):
    """A local Excel, Wind add-in or response error."""


def _run(directory, timeout):
    if os.name != "nt":
        raise WindExcelError(
            "Wind requires Windows, desktop Excel and a signed-in Wind add-in."
        )
    command = [
        "powershell.exe",
        "-NoProfile",
        "-NonInteractive",
        "-File",
        str(Path(__file__).with_name("refresh.ps1")),
        "-RequestFile",
        str(directory / "request.json"),
        "-OutputFile",
        str(directory / "response.xlsx"),
    ]
    try:
        subprocess.run(
            command,
            check=True,
            capture_output=True,
            timeout=timeout + 60,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
    except subprocess.TimeoutExpired as exc:
        raise WindExcelError(
            "Excel did not respond. Check for an Excel or Wind dialog."
        ) from exc
    except subprocess.CalledProcessError as exc:
        detail = (
            (exc.stderr or exc.stdout or b"").decode("utf-8", errors="replace").strip()
        )
        raise WindExcelError(
            f"Wind Excel failed. Check parameters, add-in and login. {detail[:800]}"
        ) from exc
    except OSError as exc:
        raise WindExcelError(f"Could not start Windows PowerShell: {exc}") from exc


@contextmanager
def response(request, timeout, prepare=None):
    if type(timeout) is not int or not 1 <= timeout <= 3600:
        raise ValueError("timeout must be an integer number of seconds in [1, 3600]")
    with TemporaryDirectory(prefix="wind-excel-") as tmp:
        folder = Path(tmp)
        (folder / "request.json").write_text(
            json.dumps({**request, "timeout": timeout}), encoding="utf-8"
        )
        if prepare:
            prepare(folder / "request.xlsx")
        _run(folder, timeout)
        with saved_sheet(folder / "response.xlsx") as sheet:
            yield sheet


@contextmanager
def saved_sheet(path):
    # A failed validation may retain a partially consumed row iterator via its
    # traceback. Explicitly close the file before Windows removes the directory.
    try:
        with open(path, "rb") as stream:
            book = load_workbook(stream, read_only=True, data_only=True)
            try:
                yield book.worksheets[0]
            finally:
                book.close()
    except (OSError, BadZipFile) as exc:
        raise WindExcelError("Excel did not save a readable result workbook.") from exc
