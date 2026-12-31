"""China-local start window for unattended Tinysoft acquisition only."""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")


def automatic_window(stamp=None):
    """Keep morning jobs and prevent evening / late catch-up from opening a session."""
    stamp = stamp or datetime.now(SHANGHAI)
    if stamp.tzinfo is None:
        raise ValueError("timezone_required")
    return stamp.astimezone(SHANGHAI).hour < 12


def prior_close(stamp):
    if not automatic_window(stamp):
        raise ValueError("outside_tinysoft_window")
    return stamp.astimezone(SHANGHAI).date() - timedelta(days=1)


def uses_tinysoft(task):
    return task.startswith("tinysoft_") or task == "halt_check"
