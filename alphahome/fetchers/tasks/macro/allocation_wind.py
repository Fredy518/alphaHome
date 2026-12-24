"""Wind WSD fund NAVs and named market benchmarks from the desktop add-in."""
import asyncio
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd

from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.wind.wind_excel import wsd_jobs
from .allocation_markets import KeyedSeriesTask

NAV_CODES = """ACWI.O AGG.P BIL.P BND.O BNDW.O BNDX.O BWX.P DBC.P EEM.P EFA.P EMB.O EWJ.P
EWY.P FXI.P GLD.P GSG.P HYG.P IAU.P IEF.O IGOV.O IWM.P LQD.P MCHI.O PDBC.O QQQ.O SGOV.N SHY.O
SPY.P TIP.P TLT.O USO.P UUP.P VEA.P VGK.P VNQ.P VNQI.O VOO.P VT.P VTI.P VWO.P WIP.P""".split()
MARKET_CODES = """SPTAUUSDOZ.IDC AU9999.SGE CA.LME SPGSCI.SPI SPGSCITR.SPI SPGSCIP.SPI MOVE.GI
TPX.GI GPCSP006.FI FISAULM.FI USDSAR.FX""".split()
HK_BENCHMARKS = set("""HSCGSI.HI HSHCI.HI HSBIO.HI HSIII.HI HSCEI.HI HSHYLV.HI HSIDI.HI HSCSOE.HI
931787.CSI 931574.CSI 930914.CSI H30106.CSI H11153.CSI SPNCSCHN.SPI""".split())
CN_BENCHMARKS = set("930604.CSI H30533.CSI 930796.CSI 931456.CSI 931127.CSI 931790.CSI".split())
US_BENCHMARKS = set("NDXTMC.GI NBI.GI SPSIOP.SPI SPSIBI.SPI SPTR500N.SPI SP5CSSUP.SPI 750108.MI".split())


def market_settings(code):
    if code in NAV_CODES or code in US_BENCHMARKS:
        return "America/New_York", "TradingCalendar=NYSE", "XNYS"
    if code in HK_BENCHMARKS:
        return "Asia/Hong_Kong", "TradingCalendar=HKEX", "XHKG"
    if code in CN_BENCHMARKS or code == "AU9999.SGE":
        return "Asia/Shanghai", "TradingCalendar=SSE", "XSHG" if code in CN_BENCHMARKS else None
    if code == "TPX.GI":
        return "Asia/Tokyo", "Days=Weekdays", "XTKS"
    if code in ("CA.LME","SPTAUUSDOZ.IDC","GPCSP006.FI","FISAULM.FI","USDSAR.FX"):
        return "Europe/London", "TradingCalendar=LSE", None
    return "America/New_York", "TradingCalendar=NYSE", None


def wsd_batch(jobs):
    import exchange_calendars as xcals

    frames = []
    for job, data in zip(jobs, wsd_jobs(jobs, batch_size=12), strict=True):
        # Positive levels are specific to this asset universe, not to WSD.
        if not pd.api.types.is_numeric_dtype(data.value) or pd.api.types.is_bool_dtype(data.value):
            raise ValueError(f"Invalid WSD observation for {job['code']}")
        if (data.value < 0).any():
            raise ValueError(f"Unexpected negative WSD value for {job['code']}")
        frame = data.loc[data.value > 0, ["code", "date", "value"]].rename(
            columns={"code": "series_id"}
        )
        if frame.empty:
            raise ValueError(f"No valid Wind {job['field']} observations for {job['code']}")
        if job.get("mic"):
            mic = job["mic"]
            floor, ceiling = pd.Timestamp(frame.date.min()), pd.Timestamp(frame.date.max())
            start = floor - pd.Timedelta(days=8)
            bound = xcals.get_calendar(mic).bound_min()
            if bound is not None:
                start = max(start, bound)
            if start > ceiling:
                continue
            calendar = xcals.get_calendar(mic, start=start, end=ceiling+pd.Timedelta(days=8))
            frame = frame[frame.date.isin(set(calendar.sessions.date))]
        frames.append(frame)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


@task_register()
class WindAllocationHistory(KeyedSeriesTask):
    name = "wind_global_asset_history"
    table_name = "global_asset_history"
    data_source = "wind"
    description = "美国及全球债券ETF单位净值、伦敦金、上海金、LME铜与标普GSCI指数"
    default_start_date = "19700101"
    default_concurrent_limit = 1
    symbols = tuple(NAV_CODES + MARKET_CODES + sorted(HK_BENCHMARKS | CN_BENCHMARKS | US_BENCHMARKS))

    async def get_batch_list(self, **kwargs):
        windows = await super().get_batch_list(**kwargs)
        jobs = []
        for w in windows:
            code = w["symbol"]
            zone, options, mic = market_settings(code)
            now = datetime.now(ZoneInfo(zone))
            cutoff = now.date() if now.hour >= 19 else now.date() - timedelta(days=1)
            end = min(cutoff, pd.Timestamp(w["end_date"]).date())
            start = pd.Timestamp(w["start_date"]).date()
            if start <= end:
                jobs.append(dict(code=code, field="nav" if code in NAV_CODES else "close",
                                 start=start.isoformat(), end=end.isoformat(), options=options, mic=mic))
        recent, historical = [], []
        for job in jobs:
            days = (pd.Timestamp(job["end"]) - pd.Timestamp(job["start"])).days
            (recent if days <= 90 else historical).append(job)
        return [*({"jobs": historical[i:i+5]} for i in range(0,len(historical),5)),
                *({"jobs": recent[i:i+12]} for i in range(0,len(recent),12))]

    async def fetch_batch(self, params, stop_event=None):
        return await asyncio.to_thread(wsd_batch, params["jobs"])
