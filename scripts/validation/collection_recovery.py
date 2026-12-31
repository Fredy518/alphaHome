"""Local historical fixtures only. No export retained beyond the test run."""

import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from alphahome.governance.local import snapshot


def run(manifest, out):
    with tempfile.TemporaryDirectory(prefix="ah-recover-") as temp:
        with snapshot(timeout=60) as q:
            for table, where in (
                (
                    "massive.stock_us_daily",
                    "trade_date between '2026-12-11' and '2026-12-24'",
                ),
                (
                    "massive.stock_us_basic",
                    "snapshot_date between '2026-12-11' and '2026-12-24'",
                ),
                (
                    "msci.global_equity_net_return",
                    "date between '2026-12-04' and '2026-12-18'",
                ),
                ("tushare.hk_basic", "true"),
            ):
                path = Path(temp) / (table.replace(".", "_") + ".csv")
                with path.open("xb") as stream:
                    q.copy_expert(
                        f"COPY (SELECT * FROM {table} WHERE {where}) TO STDOUT WITH (FORMAT CSV, HEADER, ENCODING 'UTF8')",
                        stream,
                    )
        env = dict(
            os.environ,
            AH_RECOVERY_FIXTURES=temp,
            AH_INTAKE_TEST_MANIFEST=str(manifest.resolve()),
            AH_RECOVERY_SUMMARY=str(out.resolve()),
        )
        return subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "pytest",
                "-q",
                "--tb=short",
                "-p",
                "no:cacheprovider",
                "tests/integration/test_collection_recovery.py",
            ],
            env=env,
            check=False,
        ).returncode


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    raise SystemExit(run(args.baseline, args.out))
