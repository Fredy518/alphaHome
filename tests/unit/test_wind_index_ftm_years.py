"""Backfill ledger and historical coverage tests. No database or add-in access."""

import json
from unittest.mock import Mock
import pandas as pd
import pytest
from scripts.production import wind_index_ftm_years as history
from scripts.production import wind_index_ftm_publish as publish
from alphahome.fetchers.sources.wind.wind_excel._inputs import formula

DATES = ["2024-07-31", "2024-08-30", "2024-09-30"]
CODE = "000905.SH"


@pytest.fixture
def batch_case(tmp_path, monkeypatch):
    monkeypatch.setattr(history, "D", tmp_path)
    monkeypatch.setattr(history, "snapshot", lambda cur: [])
    keys = [[d, CODE, f] for d in DATES for f in history.FIELDS]

    def data(jobs, batch_size, timeout):
        assert len(jobs) == batch_size == 9
        return pd.DataFrame(
            [
                dict(
                    code=c,
                    field=f,
                    status="value",
                    value=[20, 100, 125][i % 3],
                    error="",
                    formula=formula("WSS", c, f, options="tradeDate=" + d),
                )
                for i, (d, c, f) in enumerate(keys)
            ],
            dtype=object,
        )

    provider = Mock(side_effect=data)
    monkeypatch.setattr(history.wind_excel, "wss_jobs", provider)
    return {"jobs": {"2024Q3": keys}}, provider


def test_replay_quarter_validates_each_date_and_never_resends(batch_case, tmp_path):
    p, provider = batch_case
    result = history.batch(Mock(), p, "2024Q3", send=True)
    rows, issues = history.assess(result)
    assert [str(r[0]) for r in rows] == DATES and not issues
    assert all(r[5] == 16 for r in rows)
    assert history.batch(None, p, "2024Q3", send=True) == result
    f = tmp_path / "2024Q3.json"
    corrupt = json.loads(f.read_text(encoding="utf8"))
    corrupt["rows"][0]["value"] = 9999
    f.write_text(json.dumps(corrupt), encoding="utf8")
    with pytest.raises(ValueError):
        history.batch(None, p, "2024Q3", send=True)
    provider.assert_called_once()


def test_no_send_for_preexisting_key_or_previous_request(
    batch_case, monkeypatch, tmp_path
):
    p, provider = batch_case
    monkeypatch.setattr(history, "snapshot", lambda cur: [(DATES[0], CODE)])
    with pytest.raises(ValueError, match="existing keys"):
        history.batch(Mock(), p, "2024Q3", send=True)
    monkeypatch.setattr(history, "snapshot", lambda cur: [])
    history.record(tmp_path / "prior.sent", {"keys": [p["jobs"]["2024Q3"][0]]})
    with pytest.raises(ValueError, match="duplicate requests"):
        history.batch(Mock(), p, "2024Q3", send=True)
    provider.assert_not_called()


def test_ambiguous_failure_is_never_retried(batch_case):
    p, provider = batch_case
    with pytest.raises(ValueError, match="no reissue"):
        history.batch(None, p, "2024Q3")
    provider.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        history.batch(Mock(), p, "2024Q3", send=True)
    with pytest.raises(ValueError, match="no reissue"):
        history.batch(Mock(), p, "2024Q3", send=True)
    provider.assert_called_once()


def test_published_dates_bound_the_expected_universe():
    dates = ["2026-01-30", "2026-02-27"]
    codes = ["000300.SH", "000905.SH", "000906.SH", "000510.SH"]
    plan = dict(
        days=dates,
        meta=[
            [c, "x", "broad", dates[1] if c == codes[-1] else dates[0]] for c in codes
        ],
    )
    old = [
        [d, c, 10, 100, 125, 8]
        for d in dates
        for c in codes
        if c != codes[-1] or d == dates[1]
    ]
    _, summary = publish.check_year(plan, old, "2026")
    assert summary["expected"] == 7
    with pytest.raises(ValueError, match="coverage"):
        publish.check_year(plan, old[:-1], "2026")
    with pytest.raises(ValueError, match="coverage"):
        publish.check_year(plan, old + [[dates[0], codes[-1], 10, 100, 125, 8]], "2026")
