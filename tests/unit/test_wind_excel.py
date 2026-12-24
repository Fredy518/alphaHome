"""Offline workbook fixtures. No Wind subscription, desktop, or database required."""

import base64
import io
import json
import zipfile
from datetime import date, datetime

import pytest
from openpyxl import Workbook, load_workbook

from alphahome.fetchers.sources.wind import wind_excel as wind
from alphahome.fetchers.sources.wind.wind_excel import _bridge
from alphahome.fetchers.tasks.macro.allocation_wind import wsd_batch


@pytest.fixture
def bridge(monkeypatch):
    calls = []
    sheets = []

    def execute(folder, timeout):
        request = json.loads((folder / "request.json").read_text(encoding="utf8"))
        assert request["timeout"] == timeout
        calls.append((request, folder))
        rows = sheets.pop(0)
        if callable(rows):
            rows = rows(folder)
        book = Workbook()
        for row in rows:
            book.active.append(row)
        book.save(folder / "response.xlsx")
        book.close()

    monkeypatch.setattr(_bridge, "_run", execute)
    return calls, sheets


def test_wss_batches_types_options_and_cleanup(bridge):
    calls, sheets = bridge
    sheets.extend([[[0, "停牌一天"], [1.01, "交易"]], [[1.23, "交易"]]])
    result = wind.wss(
        "A,B,C",
        ["close", "trade_status"],
        "20261218",
        options="priceAdj=U;",
        batch_size=2,
    )
    assert result.columns.tolist() == ["code", "date", "close", "trade_status"]
    assert result.code.tolist() == ["A", "B", "C"]
    assert result.close.tolist() == [0, 1.01, 1.23]
    assert result.trade_status.iloc[0] == "停牌一天"
    assert result.date.iloc[0] == date(2026, 12, 18)
    assert [request["rows"] for request, _ in calls] == [2, 1]
    assert (
        calls[0][0]["formulas"][1]
        == '=WSS("A","trade_status","tradeDate=2026-12-18","priceAdj=U")'
    )
    assert all(not folder.exists() for _, folder in calls)


@pytest.mark.parametrize(
    "value", ["#N/A", "Fetching...", "#VALUE!", None, "无权限", "无法读取数据！"]
)
def test_snapshot_rejects_failed_or_pending_cell(bridge, value):
    calls, sheets = bridge
    sheets.append([[2, value]])
    with pytest.raises(wind.WindExcelError):
        wind.wss("A", "close,volume", "20261218")
    assert not calls[0][1].exists()


def test_wsd_multiple_fields_dates_and_nonpositive(bridge):
    calls, sheets = bridge
    sheets.append(
        [
            ["2026-12-16", -1, None, "2026/12/16", 0],
            [datetime(2026, 12, 17), 0, None, datetime(2026, 12, 17), 42],
            [46374, 1],
        ]
    )
    frame = wind.wsd("A", "chg,volume", "20261216", "2026-12-18", "TradingCalendar=SSE")
    assert frame.value.tolist() == [-1, 0, 1, 0, 42]
    assert frame.field.tolist() == ["chg"] * 3 + ["volume"] * 2
    assert frame.date.iloc[2] == date(2026, 12, 18)
    assert (
        calls[0][0]["formulas"][1]
        == '=WSD("A","volume","2026-12-16","2026-12-18","TradingCalendar=SSE")'
    )


@pytest.mark.parametrize(
    "rows",
    [
        [["2026-12-16", 1], ["2026-12-16", 2]],
        [["2026-12-22", 1]],
        [["2026-12-16", "#N/A"]],
        [["2026-12-16", 1, 3]],
        [["2026-12-16", None]],
    ],
)
def test_wsd_rejects_bad_series(bridge, rows):
    bridge[1].append(rows)
    with pytest.raises(wind.WindExcelError):
        wind.wsd("A", "close", "20261216", "20261218")


def test_alphahome_only_accepts_positive_levels(bridge):
    bridge[1].extend([[["2026-12-16", 0], ["2026-12-17", 2]], [["2026-12-16", -1]]])
    jobs = [dict(code="A", field="close", start="2026-12-16", end="2026-12-17")]
    assert wsd_batch(jobs).to_dict("records") == [
        dict(series_id="A", date=date(2026, 12, 17), value=2)
    ]
    with pytest.raises(ValueError, match="negative"):
        wsd_batch(jobs)


def edb_rows(code="G1147401", freq="日"):
    headers = [
        "Wind",
        "国家",
        "指标名称",
        "频率",
        "单位",
        "指标ID",
        "时间区间",
        "来源",
        "更新时间",
    ]
    rows = [(key, {"频率": freq, "指标ID": code}.get(key, "")) for key in headers]
    return [
        *rows,
        (datetime(2026, 12, 16), -0.5),
        (datetime(2026, 12, 17), 0),
        (datetime(2026, 12, 18), -999999),
    ]


def test_edb_packed_request_and_zero_policies(bridge):
    def inspect(folder):
        book = load_workbook(folder / "request.xlsx")
        cell = book.active["A1"]
        assert cell.value == "=edb()"
        with zipfile.ZipFile(
            io.BytesIO(base64.b64decode(cell.comment.text))
        ) as archive:
            packed = archive.read("0")
        book.close()
        assert packed[:8] == b"EDB\x00\n\x00\x00\x00"
        config = json.loads(packed[8:])
        assert config["metric"][0]["code"] == "G1147401"
        assert config["timeFrameSetting"]["obsFrom"] == "20261216"
        assert config["timeFrameSetting"]["obsTo"] == "20261218"
        return edb_rows()

    bridge[1].extend([inspect, edb_rows(), edb_rows()])
    args = ("G1147401", "2026-12-16", date(2026, 12, 18))
    assert wind.edb(*args).value.tolist() == [-0.5, 0]
    assert wind.edb(*args, zero_policy="drop").value.tolist() == [-0.5]
    with pytest.raises(wind.WindExcelError, match="zeros"):
        wind.edb(*args, zero_policy="raise")


@pytest.mark.parametrize(
    "rows",
    [
        edb_rows("WRONG"),
        edb_rows(freq="月"),
        edb_rows()[:9],
        edb_rows() + edb_rows()[-1:],
    ],
)
def test_edb_rejects_bad_metadata_or_dates(bridge, rows):
    bridge[1].append(rows)
    with pytest.raises(wind.WindExcelError):
        wind.edb("G1147401", "20261216", "20261218")
    assert not bridge[0][0][1].exists()


def test_edb_monthly(bridge):
    def inspect(folder):
        book = load_workbook(folder / "request.xlsx")
        with zipfile.ZipFile(
            io.BytesIO(base64.b64decode(book.active["A1"].comment.text))
        ) as z:
            assert json.loads(z.read("0")[8:])["metric"][0]["freq"] == 4
        book.close()
        return edb_rows("M0001383", "月")[:9] + [(datetime(2026, 10, 31), 4.4)]

    bridge[1].append(inspect)
    data = wind.edb("M0001383", "20261001", "20261031", frequency="M")
    assert data.date.tolist() == [date(2026, 10, 31)]


@pytest.mark.parametrize(
    "call",
    [
        lambda: wind.wss('A","a")&HYPERLINK("x', "close", "20261218"),
        lambda: wind.wss("A", "close", "20261218", options="tradeDate=20261219"),
        lambda: wind.wss(["A", "a"], "close", "20261218"),
        lambda: wind.wss("A", "close", "20261218", timeout=0),
        lambda: wind.wsd("A", "close", "20261218", "20261216"),
        lambda: wind.wsd("A", "close", "20261218", "20261218", options='X="bad"'),
        lambda: wind.edb([], "20261216", "20261218"),
        lambda: wind.edb("A", "20261216", "20261218", batch_size=0),
        lambda: wind.edb("A", "20261216", "20261218", zero_policy="unknown"),
        lambda: wind.edb("A", "20261216", "20261218", frequency="bad"),
    ],
)
def test_rejects_invalid_requests_before_launching_excel(bridge, call):
    with pytest.raises(ValueError):
        call()
    assert not bridge[0]


def test_wss_jobs_separates_options_and_reports_each_status(bridge):
    calls, sheets = bridge
    sheets.append([[31.7], ["无法读取数据！"], [None], [0]])
    data = wind.wss_jobs(
        [
            dict(code="A", field="roe", options="rptDate=2025-12-31;rptType=1;unit=1"),
            dict(code="A", field="bad", trade_date="20261218"),
            dict(code="B", field="unknown", trade_date="20261218"),
            dict(code="A", field="volume", trade_date="20261218", options="PriceAdj=U"),
        ]
    )
    assert data.status.tolist() == ["value", "error", "blank", "value"]
    assert data.value.tolist() == [31.7, None, None, 0]
    assert (
        calls[0][0]["formulas"][0]
        == '=WSS("A","roe","rptDate=2025-12-31","rptType=1","unit=1")'
    )
    assert (
        calls[0][0]["formulas"][3]
        == '=WSS("A","volume","tradeDate=2026-12-18","PriceAdj=U")'
    )


def test_wsd_options_not_one_string(bridge):
    calls, sheets = bridge
    sheets.append([["2026-12-18", 109]])
    wind.wsd("A", "close", "20261218", "20261218", "TradingCalendar=SSE;PriceAdj=U")
    assert calls[0][0]["formulas"] == [
        '=WSD("A","close","2026-12-18","2026-12-18","TradingCalendar=SSE","PriceAdj=U")'
    ]


def _members():
    return [
        [datetime(2026, 11, 30), f"{i + 600001}.SH", f"Member {i}", "行业", 2.0]
        for i in range(50)
    ]


def test_weights_and_effective_dates(bridge):
    calls, sheets = bridge
    sheets.extend([_members(), [row[:3] for row in _members()]])
    data = wind.wset("indexconstituent", "000016.SH", "20261218")
    assert data.request_date.iloc[0] == date(2026, 12, 18)
    assert data.weight_date.iloc[0] == date(2026, 11, 30)
    assert data.weight_complete.all()
    assert data.weight_pct.sum() == 100
    assert calls[0][0]["formulas"] == [
        '=WSET("indexconstituent","date=2026-12-18","windcode=000016.SH")'
    ]
    assert len(wind.wset("sectorconstituent", "000016.SH", "20261130")) == 50


def test_incomplete_weight_keeps_raw_dates_without_rescaling(bridge):
    rows = _members()
    rows[-1][0] = datetime(2026, 12, 18)
    rows[-1].pop()
    bridge[1].extend([rows, rows])
    args = ("indexconstituent", "000016.SH", "20261218")
    with pytest.raises(wind.WindExcelError, match="missing=1"):
        wind.wset(*args)
    data = wind.wset(*args, allow_partial=True)
    assert data.weight_pct.sum() == 98 and data.weight_pct.isna().sum() == 1
    assert data.weight_date.isna().sum() == 1 and not data.weight_complete.any()


@pytest.mark.parametrize(
    "defect", ["size", "duplicate", "date", "negative", "weight", "layout"]
)
def test_invalid_index(bridge, defect):
    rows = _members()
    if defect == "size":
        rows.pop()
    if defect == "duplicate":
        rows[1][1] = rows[0][1]
    if defect == "date":
        rows[0][0] = datetime(2026, 12, 19)
    if defect == "negative":
        rows[0][4] = -1
    if defect == "weight":
        rows[0][4] = 0
    if defect == "layout":
        rows[0].append("extra")
    bridge[1].append(rows)
    with pytest.raises(wind.WindExcelError):
        wind.wset("indexconstituent", "000016.SH", "20261218")


def test_calendar_and_count(bridge):
    calls, sheets = bridge
    sheets.extend([[["2026-12-16"], [datetime(2026, 12, 17)], [46374]], [[3]]])
    assert wind.tdays("20261216", "20261218").date.iloc[-1] == date(2026, 12, 18)
    assert wind.tdays_count("20261216", "20261218") == 3
    assert calls[1][0]["formulas"] == [
        '=TDAYSCOUNT("2026-12-16","2026-12-18","TradingCalendar=SSE")'
    ]


def test_minute_interval_and_zero_volume(bridge):
    calls, sheets = bridge
    rows = [["2026-12-18 09:35", 0], [datetime(2026, 12, 18, 9, 40), 103], [None, None]]
    sheets.extend([rows, rows])
    args = ("A", "volume", "2026-12-18 09:30", "2026-12-18 09:40")
    df = wind.wsi(*args)
    assert df.timestamp.dt.minute.tolist() == [35, 40] and df.value.tolist() == [0, 103]
    assert calls[0][0]["formulas"][0].endswith('"BarSize=5")')
    with pytest.raises(wind.WindExcelError):
        wind.wsi(*args, minutes=15)


def test_rtd(bridge):
    calls, sheets = bridge
    sheets.extend([[[10.5, "15:01:02"]], [[10.5, "no clock"]]])
    snap = wind.rtd_snapshot("A")
    assert snap.price.iloc[0] == 10.5 and snap.update_time.iloc[0].hour == 15
    assert calls[0][0]["formulas"][0] == '=RTD("wdf.rtq",,"A","Rt_Price","RT_Price")'
    with pytest.raises(wind.WindExcelError):
        wind.rtd_snapshot("A")


def test_portfolio_zero_is_ambiguous_but_volume_zero_is_valid(bridge):
    bridge[1].extend([[[0], [0]], [[0]]])
    data = wind.wss_jobs(
        [
            dict(code="A", field="prt_bad", options="rptDate=2026-06-30"),
            dict(code="A", field="volume", trade_date="20261218"),
        ]
    )
    assert data.status.tolist() == ["ambiguous_zero", "value"]
    with pytest.raises(wind.WindExcelError, match="Ambiguous"):
        wind.wss("A", "prt_bad", "20261218")


def test_offline_catalog(bridge):
    assert "west_netprofit_fy1" in set(wind.search("FY1 净利润", api="wss").field)
    assert wind.search("USDCNY.FX").empty
    assert not wind.search("USDCNY.FX", include_unverified=True).empty
    assert "sample" not in wind.search().columns
    assert not bridge[0]


def test_index_snapshot_catalog(bridge):
    topic = wind.search("指数专题", api="wss")
    assert len(topic) == 20
    assert len(topic.drop_duplicates(["code", "field", "period"])) == len(topic)
    assert set(wind.search("沪深300 预测市盈率").field) == {
        "estpe_fy1",
        "estpe_fy2",
        "estpe_fy3",
    }
    assert set(wind.search("国债总财富 久期").code) == {"CBA00601.CS"}
    assert wind.search("指数专题 avg_value_ytm").empty
    assert len(wind.search("指数专题", include_unverified=True)) == 24
    assert not bridge[0]


def test_ftm_offline(bridge):
    assert (
        wind.ftm_netprofit("2024-07-01", current_year_profit=100, next_year_profit=120)
        == 110
    )
    assert (
        wind.ftm_netprofit("20260105", current_year_profit=365, next_year_profit=730)
        == 370
    )
    assert (
        wind.ftm_netprofit(
            date(2025, 12, 31), current_year_profit=80, next_year_profit=92
        )
        == 92
    )
    assert wind.ftm_pe(fy_pe=12, fy_profit=100, ftm_profit=120) == 10
    assert not bridge[0]


@pytest.mark.parametrize("bad", [0, -1, None, float("inf"), float("nan"), True])
def test_ftm_invalid(bad, bridge):
    with pytest.raises(ValueError):
        wind.ftm_pe(fy_pe=10, fy_profit=15, ftm_profit=bad)
    assert not bridge[0]


def test_revision_index_catalog(bridge):
    rows = wind.search("盈利修正", api="WSS")
    assert len(rows) == 11 and len(wind.search("盈利修正 沪深300", api="WSS")) == 3
    assert set(rows.code) == {"000300.SH", "801120.SI", "300972.SZ"}
    assert set(rows.unit) == {"元"} and set(rows.tested) == {"2026-12-24"}
    assert not rows[["code", "field", "period"]].duplicated().any()
    assert not bridge[0]


def test_revision_time_membership_and_unknown(bridge):
    # Calendar day one elapsed. Common earnings 80 -> 84, 20 removed, 10 added.
    opts = dict(start_ftm=100, end_ftm=95, current_year_profit=93, next_year_profit=458)
    r = wind.ftm_revision("20250101", "20250102", **opts)
    assert r["raw"] == pytest.approx(-0.05)
    assert r["time"] == pytest.approx(0.01)
    assert r["ex_time"] == pytest.approx(-0.06)
    assert r["composition"] is r["common_rate"] is None
    r = wind.ftm_revision(
        "20250101",
        "20250102",
        **opts,
        added_at_start_weight=10,
        removed_at_start_weight=20,
    )
    assert r["common_rate"] == pytest.approx(0.05)
    assert r["composition"] == pytest.approx(-0.10)
    assert not bridge[0]


def test_revision_clock(bridge):
    for a, b, x, y, near, far in [
        ("20251231", "20260105", 365, 370, 365, 730),
        ("20240630", "20240701", 548, 549, 366, 732),
        ("20260430", "20260506", 485, 491, 365, 730),
    ]:
        r = wind.ftm_revision(
            a,
            b,
            start_ftm=x,
            end_ftm=y,
            current_year_profit=near,
            next_year_profit=far,
            added_at_start_weight=0,
            removed_at_start_weight=0,
        )
        assert r["common_rate"] == pytest.approx(0)
        assert r["time"] == pytest.approx(r["raw"])
    assert not bridge[0]


@pytest.mark.parametrize(
    "change",
    [
        dict(start="2025-12-30"),
        dict(start="20260105"),
        dict(end_ftm=366),
        dict(start_ftm=0),
        dict(removed_at_start_weight=1),
        dict(removed_at_start_weight=365, added_at_start_weight=0),
        dict(current_year_profit=float("nan")),
    ],
)
def test_revision_invalid(change, bridge):
    opts = dict(
        start="20251231",
        end="20260105",
        start_ftm=365,
        end_ftm=370,
        current_year_profit=365,
        next_year_profit=730,
    )
    with pytest.raises(ValueError):
        wind.ftm_revision(**(opts | change))
    assert not bridge[0]


def test_ftm_index_catalog(bridge):
    rows = wind.search("FTM核验")
    assert len(rows) == 23 and set(rows.code) == {"000300.SH", "801120.SI"}
    assert (rows.field == "west_netprofit_ftm").sum() == 13
    assert not rows[["code", "field", "period"]].duplicated().any()
    assert not bridge[0]


def test_annual_roll_catalog(bridge):
    rows = wind.search("FY1切换")
    assert len(rows) == 24
    assert set(rows.api) == {"WSS"}
    assert not rows[["code", "field", "period"]].duplicated().any()
    assert len(wind.search("FY1切换 食品饮料 预测市盈率")) == 3
    assert rows.field.value_counts().to_dict() == {
        "west_netprofit_fy1": 12,
        "west_netprofit_fy2": 6,
        "estpe_fy1": 4,
        "estpe_fy2": 2,
    }
    for code in ("000300.SH", "801120.SI"):
        for year in (2025, 2026):
            day = rows[(rows.code == code) & (rows.period == f"{year}-04-30")]
            assert {"west_netprofit_fy1", "west_netprofit_fy2"} <= set(day.field)
    assert not bridge[0]


def test_history_catalog_scope(bridge):
    rows = wind.search("历史有效性")
    assert len(rows) == 24
    assert set(rows.code) == {"000300.SH", "801120.SI"}
    assert set(rows.api) == {"WSS"}
    assert set(rows.tested) == {"2026-12-23"}
    assert rows[["code", "period", "field"]].duplicated().sum() == 0
    assert rows.field.value_counts().to_dict() == {
        "west_netprofit_fy1": 13,
        "west_netprofit_fy2": 2,
        "estpe_fy1": 9,
    }
    assert rows.note.str.contains("探索性回测").all()
    assert not bridge[0]


@pytest.mark.parametrize(
    "call",
    [
        lambda: wind.wss_jobs(
            [dict(code="A", field="close", options="tradeDate=20261218")]
        ),
        lambda: wind.wss("A", "close", "20261218", "a=1,b=2"),
        lambda: wind.wset("indexconstituent", "fake", "20261218"),
        lambda: wind.wset("invalid", "000016.SH", "20261218"),
        lambda: wind.wset(
            "sectorconstituent", "000016.SH", "20261218", expected_count=300
        ),
        lambda: wind.tdays("20261218", "20261216"),
        lambda: wind.wsi(
            "A", "close", "2026-12-18 09:30", "2026-12-18 10:00", minutes=0
        ),
        lambda: wind.rtd_snapshot('A"'),
    ],
)
def test_new_endpoints_validate_inputs(bridge, call):
    with pytest.raises(ValueError):
        call()
    assert not bridge[0]
