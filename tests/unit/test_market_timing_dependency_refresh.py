"""Exercise the real CLI exit and JSON contract in a subprocess with fake tasks."""

import json
from pathlib import Path
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[2]
DRIVER = r"""
from datetime import date
from scripts.production import refresh_market_timing_dependencies as cli
import sys

case = sys.argv[1]
async def noop():
    pass
async def target_day(text):
    return True
class Task:
    async def get_latest_date(self):
        return date(2026, 12, 17) if case == 'stale' else date(2026, 12, 18)
    async def execute(self, stop_event=None):
        if case == 'raised':
            raise TimeoutError('test token=private')
        if case == 'returned':
            return {'status': 'error', 'error': 'test token=private'}
        if case == 'partial':
            return {'status': 'partial_success', 'failed_batches': 1}
        return {'status': 'success'}
async def task(*args):
    return Task()
cli.discover_tasks = lambda: None
cli.UnifiedTaskFactory.initialize = noop
cli.UnifiedTaskFactory.shutdown = noop
cli.is_trade_day = target_day
cli.get_task_instance = task
mode = 'check' if case == 'check' else 'refresh'
raise SystemExit(cli.main(['--profile', 'alphasniper', '--mode', mode, '--target-date',
                           '2026-12-18', '--force', '--json']))
"""


@pytest.mark.parametrize("case,exit_code,failed,stale", [
    ("success", 0, 0, 0), ("returned", 1, 3, 0), ("raised", 1, 3, 0),
    ("partial", 1, 3, 0), ("stale", 1, 0, 3),
])
def test_refresh_cli_process_status(case, exit_code, failed, stale):
    result = subprocess.run([sys.executable, "-B", "-c", DRIVER, case],
                            cwd=ROOT, capture_output=True, encoding="utf-8", timeout=30)
    assert result.returncode == exit_code, result.stderr
    payload = json.loads(result.stdout.splitlines()[-1])
    assert payload["status"] == ("failed" if exit_code else "success")
    assert len(payload["failed_tasks"]) == failed
    assert len(payload["stale_tasks"]) == stale
    assert len(payload["refresh_results"]) == 3
    assert "private" not in result.stdout + result.stderr


def test_check_mode_reports_freshness():
    result = subprocess.run([sys.executable, "-B", "-c", DRIVER, "check"], cwd=ROOT,
                            capture_output=True, encoding="utf-8", timeout=30)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout.splitlines()[-1])["needs_refresh"] is False
