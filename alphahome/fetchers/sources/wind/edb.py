"""AlphaHome's daily EDB policy on top of the standalone Wind Excel client."""

from .wind_excel import WindExcelError, edb
from .wind_excel._bridge import saved_sheet
from .wind_excel._edb import read_edb_sheet


def _global_observations(frame):
    # Excel may fill missing dates with zero. The real-yield series supplements
    # FRED only where a Wind observation is unambiguous.
    frame = frame.loc[frame.value != 0].reset_index(drop=True)
    spot = frame.series_id.isin(("M0067855", "G8322317"))
    if (frame.loc[spot, "value"] < 0).any():
        raise ValueError("Invalid USD spot quote")
    return frame


def _read_book(path, codes, start, end):
    try:
        with saved_sheet(path) as sheet:
            return _global_observations(read_edb_sheet(sheet, codes, start, end))
    except WindExcelError as exc:
        raise ValueError(str(exc)) from exc


def fetch_edb(codes, start, end):
    return _global_observations(edb(codes, start, end))
