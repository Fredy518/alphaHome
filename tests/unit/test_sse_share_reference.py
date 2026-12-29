from datetime import date
from decimal import Decimal
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pytest

from alphahome.fetchers.tasks.fund import sse_share_reference as ref


def test_sse_requires_both_dated_reports_and_complete_pages(monkeypatch, tmp_path):
    day = date(2026, 12, 28)

    def response(code, *, total=1, label=str(day)):
        row = dict(SEC_CODE=code, STAT_DATE=label, TOT_VOL="123.45")
        payload = dict(pageHelp=dict(total=total), result=[row])
        return SimpleNamespace(raise_for_status=lambda: None, content=json.dumps(payload).encode())

    for second, reason in [(response("511880", total=2), "incomplete"),
                           (response("511880", label="2026-12-25"), "date_or_code"),
                           (response("510050"), "duplicate")]:
        monkeypatch.setattr(ref.requests, "get", Mock(side_effect=[response("510050"), second]))
        with pytest.raises(ValueError, match=reason):
            ref.load_sse_reference(day, tmp_path)
    monkeypatch.setattr(ref.requests, "get", Mock(side_effect=[response("510050"), response("511880")]))
    rows, folder = ref.load_sse_reference(day, tmp_path)
    assert rows == {"510050.SH": Decimal("123.45"), "511880.SH": Decimal("123.45")}
    assert len(json.loads((folder / "sources.json").read_text())) == 2


@pytest.mark.asyncio
async def test_whole_shanghai_market_only_keep_evidence_and_reject_conflicts(monkeypatch):
    today = pd.Timestamp(date.today())
    data = pd.DataFrame([("159915.SZ", today, Decimal("789.01"))],
                        columns=["ts_code", "trade_date", "fd_share"])
    data.attrs["source"] = "SZSE"
    loader = Mock(return_value=({"510050.SH": Decimal("123.45")}, "test"))
    monkeypatch.setattr(ref, "load_sse_reference", loader)
    task = SimpleNamespace(db=Mock(), logger=Mock())
    task.db.fetch = AsyncMock(side_effect=[[], [("510050.SH",)]])
    result = await ref.complete_sse_market(task, data, today)
    assert len(result) == 2 and result.attrs == {"source": "SZSE", "sse_exchange_rows": 1}
    assert await ref.complete_sse_market(task, result, today) is result
    loader.assert_called_once()
    task.db.fetch = AsyncMock(side_effect=[[("510050.SH", Decimal("99"))]])
    with pytest.raises(ValueError, match="stored_value_conflict"):
        await ref.complete_sse_market(task, data, today)
    task.db.fetch = AsyncMock(side_effect=[[], [("510300.SH",)]])
    with pytest.raises(ValueError, match="previous_active_missing"):
        await ref.complete_sse_market(task, data, today)
