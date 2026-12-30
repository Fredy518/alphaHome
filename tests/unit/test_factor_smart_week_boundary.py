"""A pending change after the effective Friday contributes no earlier dates and must not conceal earlier gaps."""
from types import SimpleNamespace as Obj
from datetime import date,timedelta
import pytest
from alphahome.factors.coordinator import FactorCoordinator
from alphahome.factors.date_policy import FactorDatePolicy
from alphahome.factors.repository import FactorSourceQueryError
from alphahome.factors.source_boundary import SNAPSHOT_XMIN_KEY

fri=date(2026,12,25)
mon=date(2026,12,28)
def subject(dirty,missing=(),recovered=(),name='factor_p',cut=fri):
    plan=FactorCoordinator.__new__(FactorCoordinator)
    reg=Obj(task_name=name,source_tables=('pit.pit_financial_indicators',),history_lookback_days=730)
    def dirty_start(*a,**k):
        if isinstance(dirty,BaseException):raise dirty
        return dirty
    plan.repository=Obj(first_source_date=lambda _:date(2020,1,1),missing_dates=lambda *_:list(missing),table_date_stats=lambda _:dict(first_calc_date=date(2020,1,1)),
        dirty_start_date=dirty_start,historical_g_recovery_dates=lambda *_:list(recovered))
    plan.governance=Obj(latest_source_watermarks=lambda _: {SNAPSHOT_XMIN_KEY:100,'pit.pit_financial_indicators':'2026-12-25'})
    return plan._plan_dates(reg,'smart',requested_start=None,effective_end=cut)

@pytest.mark.parametrize('kind',['factor_p','factor_g'])
def test_unfinished_week_does_not_rewrite_prior_friday(kind):
    assert subject(mon,name=kind)==[]
    assert subject(mon,name=kind,cut=fri+timedelta(days=7))==[date(2027,1,1)]
@pytest.mark.parametrize('delta',[1,2,4,6,7,33])
def test_later_change_keeps_earlier_missing_dates(delta):
    assert subject(fri+timedelta(days=delta),[fri])==[fri]
def test_g_keeps_recovered_and_missing():
    assert subject(mon,[fri],[fri-timedelta(days=7)],'factor_g')==[date(2026,12,18),fri]
def test_effective_day_is_included():
    assert subject(fri)==[fri]
    assert subject(fri-timedelta(days=8))==[date(2026,12,18),fri]
def test_next_week_is_detected_by_date_coverage_even_after_a_new_checkpoint():
    next_fri=fri+timedelta(days=7)
    assert subject(None,[next_fri],cut=next_fri)==[next_fri]
def test_bad_ranges_and_invalid_snapshots_still_block():
    with pytest.raises(ValueError):FactorDatePolicy.fridays(mon,fri)
    with pytest.raises(FactorSourceQueryError):subject(FactorSourceQueryError('snapshot','expired_or_invalid_mvcc_cursor'))
