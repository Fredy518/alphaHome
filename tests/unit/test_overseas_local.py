"""Small fixtures without a database, credentials or external downloads."""

from datetime import date
import json
from io import BytesIO
import gzip
from zipfile import ZipFile
import pytest

from alphahome.overseas import panels, sources, warehouse
from alphahome.overseas.__main__ import CADENCE, due


def test_root_is_machine_configured_and_never_relative(tmp_path, monkeypatch):
    from alphahome.overseas import __main__ as runner

    monkeypatch.setattr(runner.Path, "home", lambda: tmp_path)
    monkeypatch.delenv("ALPHAHOME_OVERSEAS_ROOT", raising=False)
    config = tmp_path / ".alphahome"
    assert runner.data_root() == config / "overseas"
    sources.save(config / "overseas.json", {"root": str(tmp_path / "existing")})
    assert runner.data_root() == tmp_path / "existing"
    monkeypatch.setenv("ALPHAHOME_OVERSEAS_ROOT", str(tmp_path / "other"))
    assert runner.data_root() == tmp_path / "other"
    monkeypatch.setenv("ALPHAHOME_OVERSEAS_ROOT", "relative")
    with pytest.raises(ValueError, match="absolute"):
        runner.data_root()


def test_audit_failure_keeps_due_group_retryable(tmp_path, monkeypatch):
    from alphahome.overseas import __main__ as runner

    state = tmp_path / "last_success.json"
    old = {"q5": {"date": "2020-01-01"}}
    sources.save(state, old)
    monkeypatch.setattr(runner, "STATE", state)
    monkeypatch.setattr(runner, "stage", lambda *_: None)
    stats = {"q5": {"rows": 7, "products": 6}}
    plan = dict(stats=stats, sha="valid")
    monkeypatch.setattr(runner, "preflight", lambda *_: plan)
    monkeypatch.setattr(
        runner.warehouse, "publish", lambda *_: dict(plan=plan, committed=True)
    )
    monkeypatch.setattr(runner.governance, "scan", lambda *a, **kw: None)
    monkeypatch.setattr(runner.verify, "verify", lambda *_: {"status": "failed"})
    report = runner.update(tmp_path, ["q5"])
    with pytest.raises(ValueError, match="verification"):
        runner.certify(tmp_path, report)
    assert json.loads(state.read_text()) == old
    assert "q5" in due(old, date.today())
    monkeypatch.setattr(
        runner.verify, "verify", lambda *_: dict(status="passed", families=stats)
    )
    runner.certify(tmp_path, report)
    assert "q5" not in due(json.loads(state.read_text()), date.today())


def test_fred_duplicate_vintage_not_double_counted(tmp_path, monkeypatch):
    from alphahome.overseas import __main__ as runner

    source = dict(blocks=[dict(freq="M", name="2026-03")])
    monkeypatch.setattr(warehouse, "product_plans", lambda *_: [source, source])
    with pytest.raises(ValueError, match="overlapping"):
        runner.preflight(tmp_path, "fred")


def packed(text):
    buf = BytesIO()
    with ZipFile(buf, "w") as z:
        z.writestr("source.csv", text)
    return buf.getvalue()


def test_monthly_returns_and_missing_codes(tmp_path):
    raw = packed(
        "This file was created using the 202610 CRSP database.\n"
        "\nAverage Value Weighted Returns -- Monthly\n,Lo,Hi\n192607,-99.99,0\n192608,1.02,-999\n"
        "\nAverage Equal Weighted Returns -- Monthly\n,Lo,Hi\n192607,-100,150\n"
    )
    m = dict(product="test", **sources.asset(tmp_path, raw, ".zip"))
    stamp, blocks = panels.french_panels(tmp_path, m)
    assert stamp == "202610"
    assert [x["measure"] for x in blocks] == ["vw_pct", "ew_pct"]
    data = gzip.decompress(sources.read(tmp_path, blocks[0]["parts"][0])).decode()
    assert data == "1926-07-31\t{NULL,0}\n1926-08-31\t{1.02,NULL}\n"
    assert blocks[1]["parts"][0]["nulls"] == 0


def test_qd_transformation_row(tmp_path):
    buf = b"sasdate,Y,Z\nfactors,0,1\ntransform,5,2\n3/1/2026,1.00,\n,,\n"
    stamp, blocks = panels.macro_panels(
        tmp_path,
        dict(product="2026-rev-08-qd.csv", **sources.asset(tmp_path, buf, ".csv")),
    )
    assert stamp == "2026-08"
    assert blocks[0]["transform"] == [5, 2]
    assert blocks[0]["parts"][0]["first"] == "2026-03-31"
    assert blocks[0]["parts"][0]["nulls"] == 1


@pytest.mark.parametrize(
    "pairs",
    [
        [("2000-01-01", ["1"]), ("2000-01-01", ["2"])],
        [("2000-01-01", ["1", "2"])],
        [("2015-12-31", ["1"]), ("2015-01-01", ["3"])],
    ],
)
def test_closed_on_bad_keys_or_width(tmp_path, pairs):
    with pytest.raises(ValueError):
        panels.numeric(tmp_path, pairs, ["key"])


@pytest.mark.parametrize(
    "freq,raw,expected",
    [
        ("quarterly", "year,quarter\n1967,2", "1967-06-30"),
        ("weekly", "date\n19670106", "1967-01-06"),
        ("weekly_w2w", "date\n19670111", "1967-01-11"),
        ("annual", "year\n1967", "1967-12-31"),
    ],
)
def test_q_dates(tmp_path, freq, raw, expected):
    header, row = raw.splitlines()
    blob = f"{header},R_F,R_MKT,R_ME,R_IA,R_ROE,R_EG\n{row},1,2,3,4,5,6\n".encode()
    _, blocks = panels.q_panels(
        tmp_path, dict(product="q5_" + freq, **sources.asset(tmp_path, blob, ".csv"))
    )
    assert blocks[0]["parts"][0]["first"] == expected


def test_cadence_independent(tmp_path):
    ledger = {g: dict(date="2026-12-01") for g in CADENCE}
    assert due(ledger, date(2026, 12, 7)) == []
    assert set(due(ledger, date(2026, 12, 8))) == {"members", "macro", "fred", "french"}
    assert set(due(ledger, date(2026, 12, 31))) == set(CADENCE)


def test_sha_and_cache(tmp_path):
    meta = sources.asset(tmp_path, b"raw", ".zip")
    item = dict(
        source=dict(meta, product="test", observed="d1"),
        version="1",
        group="fred",
        blocks=[],
    )
    prior = warehouse.plan_sha(item)
    item["source"]["observed"] = "d2"
    assert prior == warehouse.plan_sha(item)
    item["source"]["sha"] = "new"
    assert prior != warehouse.plan_sha(item)
    (tmp_path / meta["path"]).write_bytes(b"changed")
    with pytest.raises(ValueError):
        sources.read(tmp_path, meta)


def test_coverage_is_pinned():
    import csv

    with (warehouse.BASE / "catalog.csv").open(encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    assert len({x["type"] for x in rows}) == 338
    ff = [r for r in rows if r["domain"] == "Fama-French"]
    assert len(ff) == 297
    assert sum(x["priority"] == "已接入" for x in ff) == 12
