"""No online requests: synthetic add-in responses and read-only SQLite."""

import sqlite3
from contextlib import closing, contextmanager
from datetime import date
from unittest.mock import Mock

import pandas as pd
import pytest

from alphahome.fetchers.sources.wind import wind_excel as wind
from alphahome.fetchers.sources.wind.wind_excel import _snapshots as s

D = "2025-12-30"


def test_profile_cost():
    assert [wind.snapshot_plan(k, "2025-12-31")["values"] for k in s.GROUPS] == [
        4,
        6,
        9,
        3,
        6,
        5,
    ]
    with pytest.raises(ValueError):
        wind.snapshot_plan("macro_month", D)
    with pytest.raises(ValueError):
        wind.snapshot_plan("inferred_field", D)


def test_no_budget_no_request_and_single_claim(tmp_path, monkeypatch):
    f = Mock(
        side_effect=lambda jobs: pd.DataFrame(
            [dict(**j, value=1.0, status="value") for j in jobs]
        )
    )
    monkeypatch.setattr(s, "wss_jobs", f)
    for n in [0, 3, True, None]:
        with pytest.raises(ValueError):
            wind.snapshot("bond_risk", D, cache_dir=tmp_path, max_values=n)
    assert not f.called
    x = wind.snapshot("bond_risk", D, cache_dir=tmp_path, max_values=4)
    y = wind.snapshot("bond_risk", D, cache_dir=tmp_path)
    assert x.equals(y) and len(y) == 4 and f.call_count == 1
    assert set(x.field) == {"duration", "convexity"}


def test_failed_call_never_replays(tmp_path, monkeypatch):
    f = Mock(side_effect=wind.WindExcelError("provider refused"))
    monkeypatch.setattr(s, "wss_jobs", f)
    for msg in ["provider refused", "Already requested"]:
        with pytest.raises(wind.WindExcelError, match=msg):
            wind.snapshot("global_value", D, cache_dir=tmp_path, max_values=6)
    assert f.call_count == 1
    assert not list(tmp_path.glob("*.json"))


@pytest.mark.parametrize("bad", [None, "name", "date", "zero"])
def test_edb_identity_date_negatives_and_zero(tmp_path, monkeypatch, bad):
    fields = s._EDB["macro_month"]

    class Sheet:
        def iter_rows(self, **kwargs):
            yield [
                "指标名称",
                *[t[0] if bad != "name" else "unknown" for t in fields.values()],
            ]
            yield ["单位", *[t[1] for t in fields.values()]]
            yield ["更新时间", *(["2026-01-22"] * 5)]

    @contextmanager
    def fake(*args, **kwargs):
        yield Sheet()

    monkeypatch.setattr(s, "response", fake)
    df = pd.DataFrame(
        dict(
            series_id=list(fields),
            date=[date(2025, 12, 30 if bad == "date" else 31)] * 5,
            value=[50, 51, 0 if bad == "zero" else 11000, -15, -10],
        )
    )
    monkeypatch.setattr(s, "read_edb_sheet", lambda *a: df)

    def get():
        return wind.snapshot(
            "macro_month", "2025-12-31", cache_dir=tmp_path, max_values=5
        )

    if bad:
        with pytest.raises(wind.WindExcelError):
            get()
    else:
        assert get().value.tolist() == df.value.tolist()


def test_archive_partial_dates_and_cache_without_live(tmp_path, monkeypatch):
    path = tmp_path / "test.sqlite"
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""CREATE TABLE observation(profile,obs_date,code,field,value,unit,source,observed_at);
        CREATE TABLE definition(profile,code,field,title,api);""")
        for i, v in enumerate(wind.snapshot_plan("bond_risk", D)["cells"]):
            db.execute(
                "insert into definition values(?,?,?,?,?)",
                ("bond_risk", v["code"], v["field"], v["field"], "WSS"),
            )
            for dt in [D, "2025-12-29"] if i == 0 else [D]:
                db.execute(
                    "insert into observation values(?,?,?,?,?,?,?,?)",
                    ("bond_risk", dt, v["code"], v["field"], 2, v["unit"], "WSS", None),
                )
        db.commit()
    blocked = Mock(side_effect=AssertionError("unexpected call"))
    monkeypatch.setattr(s, "_request", blocked)
    assert wind.read_archive(path, "bond_risk").complete.sum() == 4
    assert len(wind.snapshot("bond_risk", D, cache_dir=tmp_path, archive=path)) == 4
    with pytest.raises(wind.WindExcelError, match="Partial"):
        wind.snapshot(
            "bond_risk", "2025-12-29", cache_dir=tmp_path, archive=path, max_values=4
        )
    assert not blocked.called
