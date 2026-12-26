"""Run the actual launchers against stub scripts, never live calculators."""

import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


@pytest.mark.skipif(os.name != "nt", reason="Windows batch launchers")
@pytest.mark.parametrize("path,script,args", [
    ("data_updaters/pit/start_pit_data_update", "pit_data_update_production",
     ["--target", "all", "--mode", "incremental", "--parallel"]),
    ("factor_calculators/p_factor/start_parallel_p_factor_calculation", None,
     ["--start_year", "2020", "--end_year", "2024", "--workers", "10"]),
    ("factor_calculators/p_factor/start_parallel_p_factor_calculation_quarterly", None,
     ["--start_year", "2020", "--end_year", "2024", "--workers", "16"]),
])
def test_batch_returns_child_status_from_unrelated_directory(tmp_path, path, script, args):
    root = Path(__file__).resolve().parents[2]
    source = (root / "scripts" / "production" / path).with_suffix(".bat")
    directory = tmp_path / "project with spaces" / source.relative_to(root).parent
    directory.mkdir(parents=True)
    shutil.copyfile(source, directory / source.name)
    child = directory / ((script or source.stem) + ".py")
    child.write_text(
        f"import sys, os\nassert sys.argv[1:] == {args!r}\nsys.exit(int(os.environ['STUB_EXIT']))\n",
        encoding="utf8",
    )
    for code in (0, 2, 23):
        result = subprocess.run(
            ["cmd.exe", "/d", "/c", str(directory / source.name),
             *(["all", "incremental", "true"] if script else [])],
            cwd=tmp_path, stdin=subprocess.DEVNULL, timeout=15, capture_output=True,
            env={**os.environ, "STUB_EXIT": str(code),
                 "PATH": str(Path(sys.executable).parent) + os.pathsep + os.environ["PATH"]},
        )
        assert result.returncode == code, result.stderr
