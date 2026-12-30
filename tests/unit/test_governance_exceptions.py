from datetime import date
from contextlib import nullcontext
from copy import deepcopy
import pytest

from alphahome.governance import exceptions, morning
from alphahome.governance.local import save, read, now
from alphahome.governance.vault import put
from alphahome.governance.acceptance import quality_dependencies

DAY = date(2026, 1, 5)
CODE = "000001.SZ"
EVENT = dict(
    source_table_id=127,
    ts_code=CODE,
    suspend_start_date="2026-01-05",
    suspend_start_time="09:30:00",
    suspend_end_date="2026-01-05",
    suspend_end_time="15:00:00",
)


@pytest.mark.parametrize(
    "alter",
    [
        dict(suspend_start_time="09:31:00"),
        dict(suspend_end_time="11:30:00"),
        dict(suspend_end_date=None),
        dict(suspend_end_date="2026-01-04"),
        dict(suspend_start_date="2026-01-06"),
        dict(source_table_id=125),
        dict(suspend_start_time="invalid"),
    ],
)
def test_short_halts_not_full_day(alter):
    assert exceptions.all_day(EVENT, DAY)
    assert exceptions.all_day(
        dict(EVENT, suspend_end_date=None, suspend_term="连续停牌"), DAY
    )
    assert not exceptions.all_day({**EVENT, **alter}, DAY)


def test_halts_cached_for_exact_universe(monkeypatch, tmp_path):
    scope = dict(listed=5585, no_factor=[], unexpected=[], missing=[CODE], universe="u")

    async def fetch(codes, day):
        assert codes == [CODE] and day == DAY
        return [EVENT]

    monkeypatch.setattr(exceptions, "snapshot", lambda: nullcontext(None))
    monkeypatch.setattr(exceptions, "securities", lambda *args: deepcopy(scope))
    monkeypatch.setattr(exceptions, "_read_events", fetch)
    a = exceptions.capture_halts(tmp_path, DAY)
    assert a["state"] == "verified"
    assert exceptions.capture_halts(tmp_path, DAY)["state"] == "reused"
    assert all(exceptions.check_halts(None, tmp_path, DAY)[0].values())
    scope["universe"] = "changed"
    assert not exceptions.check_halts(None, tmp_path, DAY)[0]["no_unexplained_absences"]
    scope["missing"] = list(range(65))
    with pytest.raises(ValueError, match="unknown_equity"):
        exceptions.capture_halts(tmp_path, DAY)


def test_do_not_accept_wrong_suspension_code():
    scope = dict(missing=[CODE])
    data = dict(
        universe=scope,
        day=str(DAY),
        source="tinysoft.127",
        checked=now().isoformat(),
        rows=[],
    )
    assert exceptions._explain(data, DAY, scope) == [CODE]
    with pytest.raises(ValueError, match="wrong_suspension"):
        exceptions._explain(
            dict(data, rows=[dict(EVENT, ts_code="600000.SH")]), DAY, scope
        )


def test_partial_and_lagging_triage():
    class Fake:
        def execute(self, *a):
            pass

        def __iter__(self):
            return iter(
                [
                    ("A", "境外产品", 20, 20, DAY),
                    ("B", "定开债", 20, 0, DAY),
                    ("C", "股票", 20, 0, DAY),
                ]
            )

    result = exceptions.classify_funds(Fake(), DAY, ["A", "B", "C"])
    assert [r["reason"] for r in result] == ["历史披露滞后", "定期开放待核", "未解释"]
    assert quality_dependencies(
        {
            "hard_check_ids": [
                "watermark.tinysoft_scope_input",
                "watermark.stock_blocktrade",
            ]
        }
    ) == {
        "crosscheck": ["watermark.tinysoft_scope_input", "watermark.stock_blocktrade"]
    }
    page = morning.report_page(
        dict(
            caption="早报",
            status="partial",
            pool=dict(status="pending"),
            cutoff=DAY,
            finished=now(),
            results={
                "nav": dict(
                    status="blocked",
                    missing_count=1,
                    members=["A<script>"],
                    failed=["stable_members"],
                )
            },
        )
    )
    assert "待查 1" in page and "A&lt;script&gt;" in page and "A<script>" not in page


def test_prove_pending_without_rewrite(monkeypatch, tmp_path):
    actual = {"my_key": "value"}
    target = "local"
    group = ("fund_share",)
    key = put(
        tmp_path,
        dict(
            groups={"fund_share": {"candidate": put(tmp_path, actual)}},
            target=target,
            day=DAY,
        ),
    )
    receipt = tmp_path / "receipts" / (key + ".json")
    save(receipt, dict(state="pending", plan=key))
    monkeypatch.setattr(morning, "snapshot", lambda **kw: nullcontext(None))
    monkeypatch.setattr(morning.fund_intake, "identity", lambda *a: target)
    monkeypatch.setattr(morning.fund_intake, "baseline", lambda *a: {})
    with pytest.raises(ValueError, match="uncertain_commit"):
        morning.recover_pending(tmp_path, group)
    assert read(receipt)["state"] == "pending"
    monkeypatch.setattr(morning.fund_intake, "baseline", lambda *a: actual)
    morning.recover_pending(tmp_path, group)
    assert (
        read(receipt)["pending"]["state"] == "pending"
        and read(receipt)["state"] == "verified"
    )


def test_timezone_does_not_manufacture_success(tmp_path):
    p = tmp_path / "history" / str(DAY) / "report.json"
    save(p, dict(finished="2026-01-05 08:19:00+00:00", status="passed", run="x"))
    assert morning.monitor(tmp_path, DAY)["health"] == "late"
