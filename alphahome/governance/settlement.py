"""Bounded, non-writing intake for the next-morning settlement phase.

The caller supplies the verified expected market sessions. A partial set can
identify useful observations but cannot close the obligation. Pass a fresh
task instance to each call. Only the latest closed option session is eligible
for the exchange fallback; this does not change historical MANUAL behaviour.
"""

from datetime import date, datetime
from zoneinfo import ZoneInfo

from alphahome.common.constants import UpdateTypes

TZ = ZoneInfo("Asia/Shanghai")


async def option_session(task, day: date):
    """Constrain SMART to the last previous trading day, including on holidays."""
    if (
        task.api_name not in {"opt_factor", "opt_oi_org"}
        or task.update_type != UpdateTypes.SMART
    ):
        raise ValueError("requires_latest_smart_option")
    today = datetime.now(TZ).date()
    if type(day) is not date or not 1 <= (today - day).days <= 7:
        raise ValueError("not_previous_session")
    # Require a continuous SSE calendar, never infer holidays from missing rows.
    last, span = await task.db.fetch_one(
        """SELECT max(cal_date) FILTER (WHERE is_open=1),count(distinct cal_date)
           FROM rawdata.others_calendar WHERE exchange='SSE'
           AND cal_date >= $1 AND cal_date < $2 AND is_open in (0,1)""",
        day,
        today,
    )
    if last != day or span != (today - day).days:
        raise ValueError("unconfirmed_previous_session")
    stamp = day.strftime("%Y%m%d")
    batches = await task.get_batch_list(start_date=stamp, end_date=stamp)
    if batches != [{"start_date": stamp, "end_date": stamp}] or task.sessions != [
        stamp
    ]:
        raise ValueError("option_batch_drift")
    # fetch_batch validates keys, retrieves exchange evidence only for a missing
    # full day and checks already stored keys. Do not catch or mask a conflict.
    frame = await task.fetch_batch(batches[0])
    if frame is None or frame.empty or frame.duplicated(task.primary_keys).any():
        raise ValueError("option_incomplete")
    if set(frame.trade_date.dt.date) != {day}:
        raise ValueError("option_day_drift")
    return frame


def global_coverage(day, *, expected, requested, observed):
    """Separate time-zone deferral from an empty supplier response.

    Expected codes are specific to this session. Never demand a fixed number
    of markets on exchange holidays or fill a missing bar with yesterday's.
    """
    expected, requested, observed = map(list, (expected, requested, observed))
    if type(day) is not date or not expected:
        raise ValueError("missing_session_scope")
    for codes in (expected, requested, observed):
        if len(set(codes)) != len(codes) or any(
            not isinstance(k, str) or not k for k in codes
        ):
            raise ValueError("bad_session_keys")
    required, planned, got = map(set, (expected, requested, observed))
    if not got <= planned:
        raise ValueError("unrequested_index")
    deferred = sorted(required - planned)
    unavailable = sorted((required & planned) - got)
    return {
        "business_date": day.isoformat(),
        "state": "pending" if deferred or unavailable else "covered",
        "market_not_ready": deferred,
        "source_not_returned": unavailable,
        "retry": sorted(required - got),
        "unexpected": sorted(got - required),
    }


async def global_session(task, day, expected, *, previous=None):
    """Recheck only still-missing markets; never substitute a later session."""
    if (
        task.name != "tushare_index_global"
        or type(day) is not date
        or day >= datetime.now(TZ).date()
    ):
        raise ValueError("invalid_index_session")
    stamp = day.strftime("%Y%m%d")
    required = list(expected)
    if not set(required) <= set(task.global_index_codes):
        raise ValueError("invalid_market_scope")
    prior = list(previous) if previous is not None else []
    if not set(prior) <= set(required):
        raise ValueError("unexpected_prior_keys")
    global_coverage(day, expected=required, requested=prior, observed=prior)
    batches = await task.get_batch_list(
        start_date=stamp, end_date=stamp, update_type=UpdateTypes.MANUAL
    )
    requested = list(prior)
    observed = list(prior)
    frames = []
    for params in batches:
        code = params["ts_code"]
        if code not in required or code in prior:
            continue
        if params != {"ts_code": code, "start_date": stamp, "end_date": stamp}:
            raise ValueError("index_batch_drift")
        requested.append(code)
        frame = await task.fetch_batch(params)
        if frame is None or frame.empty:
            continue
        if (
            len(frame) != 1
            or frame.ts_code.iloc[0] != code
            or frame.trade_date.dt.date.iloc[0] != day
        ):
            raise ValueError("index_key_drift")
        result = await task._process_validate_stream_frame(
            frame, params=params, stop_event=None, runtime_kwargs={}
        )
        if not result["validation"] or len(result["data"]) != 1:
            raise ValueError("invalid_index_bar")
        frames.append(result["data"])
        observed.append(code)
    return frames, global_coverage(
        day, expected=required, requested=requested, observed=observed
    )
