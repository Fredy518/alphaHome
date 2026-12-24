"""Wind Excel data retrieval for local research projects."""

from ._bridge import WindExcelError
from ._catalog import search
from ._edb import edb
from ._ftm import ftm_netprofit, ftm_pe, ftm_revision
from ._quotes import wsd, wsd_jobs, wss, wss_jobs
from ._snapshots import read_archive, snapshot, snapshot_plan
from ._tables import rtd_snapshot, tdays, tdays_count, wset, wsi

__all__ = [
    "WindExcelError",
    "search",
    "snapshot",
    "snapshot_plan",
    "read_archive",
    "ftm_netprofit",
    "ftm_pe",
    "ftm_revision",
    "edb",
    "wsd",
    "wsd_jobs",
    "wss",
    "wss_jobs",
    "wset",
    "wsi",
    "tdays",
    "tdays_count",
    "rtd_snapshot",
]
