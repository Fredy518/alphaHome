from datetime import date, timedelta
from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import pytest

from alphahome.overseas import __main__ as cli
from alphahome.overseas import jst
from alphahome.overseas.registry import CADENCE, GROUPS


def test_jst_due_independently():
    d = date(2027, 1, 1)
    ledger = {k: {"date": d.isoformat()} for k in CADENCE}
    assert GROUPS["jst"] == 1 and CADENCE["jst"] == 30
    assert "jst" not in cli.due(ledger, d + timedelta(days=29))
    assert "jst" in cli.due(ledger, d + timedelta(days=30))
    del ledger["jst"]
    assert cli.due(ledger, d) == ["jst"]


def test_discover_pair_and_guard_issuer_delivery():
    def link(ext, version=6):
        return f'<a href="/app/download/123/JSTdatasetR{version}.{ext}?t=1">data</a>'

    html = link("dta") + link("xlsx")
    ver, urls = jst.links(html)
    assert ver == 6
    dest = "https://sfff5b3ac9317c4be.jimcontent.com/download/version/1/module/123/name/JSTdatasetR6.dta"
    assert jst.approved_redirect(urls["dta"], dest) == dest
    for bad in [
        dest.replace("https:", "http:"),
        dest.replace("123", "124"),
        dest.replace("R6", "R7"),
        dest.replace(".com/", ".com.invalid/"),
    ]:
        with pytest.raises(ValueError, match="delivery"):
            jst.approved_redirect(urls["dta"], bad)
    with pytest.raises(ValueError, match="incomplete"):
        jst.links(html + link("dta", 7))
    with pytest.raises(ValueError, match="host"):
        jst.links(html.replace('href="/', 'href="https://example.org/'))


def test_license_precedes_data(monkeypatch, tmp_path):
    mock = Mock(return_value=b"unreviewed license")
    monkeypatch.setattr(jst, "download", mock)
    with pytest.raises(ValueError, match="terms"):
        jst.stage(tmp_path, tmp_path)
    mock.assert_called_once_with(jst.LICENSE)


def sample():
    assert len(set(jst.FIELDS)) == len(jst.DICT) == 59
    row = dict.fromkeys(jst.FIELDS)
    row.update(
        country="Test",
        iso="USA",
        year=2000,
        ifs=111,
        cpi=1.5,
        peg_base="NA",
        crisisJST=0,
    )
    return row


def test_preserve_marker_and_nulls():
    a = pd.DataFrame([sample()])
    b = a.copy()
    result = jst.reconcile(a, b)
    assert result.peg_base[0] == "NA" and pd.isna(result.eq_tr[0])
    for col, v in [("peg_base", ""), ("eq_tr", 0), ("cpi", 1.6)]:
        bad = b.copy()
        bad.loc[0, col] = v
        with pytest.raises(ValueError, match="disagreement"):
            jst.reconcile(a.copy(), bad)
    with pytest.raises(ValueError, match="key"):
        jst.reconcile(a.copy(), pd.concat([a, a]))


def test_transition_preserves_coverage():
    r = sample()
    assert not jst.check_transition([r], [dict(r, cpi=1.51), dict(r, year=2001)])
    for bad in ([], [dict(r, cpi=None)], [dict(r, ifs=123)]):
        with pytest.raises(ValueError):
            jst.check_transition([r], bad)


def test_stable_plan_and_annual_view(tmp_path):
    from alphahome.overseas.panels import part

    row = sample()
    row["country"] = r"Test\Test"
    content = jst.body([row])
    # JSON escapes once and PostgreSQL text COPY escapes a second time.
    assert rb"Test\\\\Test" in content

    def make():
        return part(tmp_path, content, 1, "2000-12-31", "2000-12-31", 0, 59)

    assert make() == make()
    ddl = jst.ddl()
    assert "__JST_FIELDS__" not in ddl
    for name in jst.VIEWS:
        assert "CREATE VIEW overseas_local." + name in ddl
    assert "lead(accepted_at)" in ddl
    assert "prior_year=year-1" in ddl


def test_jst_failure_does_not_cancel_other_groups(tmp_path, monkeypatch):
    def staged(path, group):
        if group == "jst":
            raise ValueError("JST release drift")

    monkeypatch.setattr(cli, "stage", staged)
    monkeypatch.setattr(cli, "preflight", lambda *args: {"sha": "a"})
    actual = cli.update(Path(tmp_path), ["jst", "fred"], dry=True)
    assert actual["results"]["jst"]["state"] == "failed"
    assert actual["results"]["fred"]["state"] == "preview"
