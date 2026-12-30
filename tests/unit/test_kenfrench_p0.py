"""Offline contracts for Ken French US files, not tied to a generated archive."""

from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock
from io import BytesIO
from zipfile import ZipFile
import pytest

from alphahome.fetchers.sources import kenfrench as kf
from scripts.production import kenfrench_p0 as job


def zipped(entries):
    buf = BytesIO()
    with ZipFile(buf, "w") as z:
        for key, val in entries.items():
            z.writestr(key, val)
    return buf.getvalue()


def test_sic_mapping_and_reordering():
    sample = zipped({"sic.txt": " 1 One   A\n  0010-0030 Test\n 2 Other   Remaining"})
    assert kf.definitions(sample, 2)["One"] == ["A", ["0010-0030 Test"]]
    with pytest.raises(ValueError):
        kf.definitions(sample, 3)
    with pytest.raises(ValueError):
        kf.unpack(zipped({"a.csv": "", "b.csv": ""}), ".csv")


@pytest.mark.parametrize("token", ["-99.99", "-999", "-999.00"])
def test_sentinels(token):
    assert kf.decode_value(token, "VW") is None
    assert kf.decode_value("0.00", "EW") == "0.00"
    assert kf.decode_value("150.00", "VW") == "150.00"


@pytest.mark.parametrize("val", ["", "nan", "-inf", "-101", "3.333", "0,1", "1e3"])
def test_reject_noncanonical(val):
    with pytest.raises(ValueError):
        kf.decode_value(val, "EW")


def test_dates():
    assert kf.period("200002", "M") == date(2000, 2, 29)
    assert kf.period("19520524", "D").weekday() == 5
    with pytest.raises(ValueError):
        kf.period("19260230", "D")


def test_daily_momentum_precedes_monthly():
    p = kf.parse_file("mom", [",Mom", "19261103,0.20"], "mom", "D", {})
    assert next(iter(p["mom.D.F"].rows)) == date(1926, 11, 3)
    p = kf.parse_file(
        "mom", [",Mom", "192701,0.23", "", ",Mom", "  1927,9.01"], "mom", "M", {}
    )
    assert list(p["mom.M.F"].rows.values()) == [["0.23"]]


@pytest.mark.parametrize(
    "rows",
    [
        [",MOM", "192701,0.23"],
        [",Mom", "192701,0.23", "192701,1.10"],
        [",Mom", "192702,1"],
        [",Mom", "192701,-999"],
        [",Mom", "192701,0,1"],
    ],
)
def test_malformed_factor(rows):
    with pytest.raises(ValueError):
        kf.parse_file("mom", rows, "mom", "M", {})


def test_size_labels_and_placeholder():
    rows = []
    for title in (
        "Average Value Weight Returns -- Monthly",
        "Average Equal Weighted Returns -- Monthly",
        "Number of Firms in Portfolios",
        "Average Firm Size",
    ):
        placeholder = "0" if title.startswith("Number") else "-99.99"
        rows.extend(
            [
                title,
                "," + ",".join(kf.SIZE).replace("Dec 2", "2-Dec"),
                "192607," + placeholder + ",1" * 18,
                "",
            ]
        )
    p = kf.parse_file("size", rows, "size", "M", {})["size.M.VW"]
    assert len(p.codes) == 18 and p.codes[9] == "Dec 2" and p.labels[9] == "2-Dec"
    rows[2] = rows[2].replace("-99.99", "2")
    with pytest.raises(ValueError):
        kf.parse_file("size", rows, "size", "M", {})


def test_file_set_and_signature():
    assert len(kf.ALL) == len(set(kf.ALL)) == 14
    with pytest.raises(ValueError):
        kf.parse({})
    h = job.manifest_of({"a": b"1", "b": b"2"})[1]
    assert h == job.manifest_of({"b": b"2", "a": b"1"})[1]
    assert h != job.manifest_of({"a": b"2", "b": b"1"})[1]


@pytest.mark.parametrize(
    "when,changed,full",
    [(29, False, False), (30, False, True), (31, True, True)],
)
def test_scheduled_probe_and_wednesday_check(monkeypatch, when, changed, full):
    probe = kf.FILES["ff3", "M"]
    log = []
    db = MagicMock()
    db.cursor.return_value.__enter__.return_value.fetchone.return_value = (
        1,
        "202610",
        "prior",
        {probe: kf.sha(b"previous")},
    )
    monkeypatch.setattr(
        job, "now", lambda: datetime(2026, 12, when, 4, 55, tzinfo=timezone.utc)
    )
    monkeypatch.setattr(job, "connect", lambda: db)

    def fetch(name):
        log.append(name)
        return b"changed" if changed else b"previous"

    def stop_at_parse(blobs):
        assert set(blobs) == set(kf.ALL)
        raise ValueError("mixed CRSP releases")

    monkeypatch.setattr(kf, "download", fetch)
    monkeypatch.setattr(kf, "parse", stop_at_parse)
    args = SimpleNamespace(verify=None, scheduled=True)
    if full:
        with pytest.raises(ValueError, match="mixed CRSP releases"):
            job.run(args)
        assert len(log) == len(set(log)) == 14
    else:
        assert job.run(args)["status"] == "probe_current"
        assert log == [probe]
    db.commit.assert_not_called()
