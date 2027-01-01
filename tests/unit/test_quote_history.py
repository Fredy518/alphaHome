import gzip
from hashlib import sha256

import pytest

from scripts.maintenance.quote_history import checked_file, columns_for


@pytest.mark.parametrize(
    ("table", "pct"), [("stock_daily", "pct_chg"), ("index_factor_pro", "pct_change")]
)
def test_column_contract_distinguishes_stock_from_index(table, pct):
    fields = [
        "ts_code",
        "trade_date",
        "open",
        "high",
        "low",
        "close",
        "pre_close",
        "change",
        pct,
        "volume",
        "amount",
    ]
    assert columns_for(table, fields + ["update_time"]) == fields
    with pytest.raises(ValueError):
        columns_for(table, fields[:-1])
    with pytest.raises(ValueError):
        columns_for("stock_daily" if table == "index_factor_pro" else "other", fields)


def test_staged_history_requires_exact_header_and_digest(tmp_path):
    path = tmp_path / "quotes.csv.gz"
    path.write_bytes(gzip.compress(b"ts_code,trade_date\n000001.SH,19901219\n"))
    part = {"file": path.name, "sha256": sha256(path.read_bytes()).hexdigest()}
    fields = ["ts_code", "trade_date"]
    assert checked_file(tmp_path, part, fields) == path
    with pytest.raises(ValueError, match="Column order"):
        checked_file(tmp_path, part, fields[::-1])
    with pytest.raises(ValueError, match="digest"):
        checked_file(tmp_path, dict(part, sha256="wrong"), fields)
    with pytest.raises(ValueError, match="Invalid input"):
        checked_file(tmp_path, dict(part, file="../quotes.csv.gz"), fields)
