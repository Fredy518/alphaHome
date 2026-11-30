from types import SimpleNamespace
from unittest.mock import AsyncMock
import logging

import pandas as pd
import pytest

from alphahome.common.task_system.base_task import BaseTask
from alphahome.common.financial_source_versions import resolve_financial_source_versions
from alphahome.fetchers.tasks.fund.szse_share_reference import reconcile_share_dates


def test_exchange_certifies_weekend_label_without_inventing_a_trading_date():
    source=pd.DataFrame({'ts_code':['159289.SZ']*2,'trade_date':['20250914','20250916'],
                         'fd_share':[42890.264,36890.264]})
    reference=pd.DataFrame({'ts_code':['159289.SZ']*2,'trade_date':['20250912','20250915'],
                            'fd_share':[42890.26,36890.26]})
    days=pd.to_datetime(['20250911','20250912','20250915','20250916'])
    result=reconcile_share_dates(source,reference,days,'20250912','20250915')
    assert result.trade_date.dt.strftime('%Y%m%d').tolist()==['20250912','20250915']
    assert result.attrs['closed_label_evidence']==[{'ts_code':'159289.SZ','supplier_date':'2025-09-14',
        'exchange_date':'2025-09-12','fd_share':'42890.26'}]
    bad=source.copy();bad.loc[0,'fd_share']=999
    with pytest.raises(ValueError,match='closed_label_unverified'):
        reconcile_share_dates(bad,reference,days,'20250912','20250915',allow_exchange_value_corrections=True)
from alphahome.fetchers.tasks.stock.tushare_stock_dividend import TushareStockDividendTask
from alphahome.fetchers.tasks.stock.tushare_stock_report_rc import TushareStockReportRcTask
from alphahome.fetchers.tasks.stock.tushare_stock_thsdaily import TushareStockThsDailyTask


def versions(values=(None, 100), flags=('0', '1')):
    return pd.DataFrame({'id': [1, 1], 'ann_date': ['20261020']*2,
                         'report_type': [1, 1], 'value': values, 'update_flag': flags})


@pytest.mark.parametrize('values', [(None, 100), (100, None), (100, 120)])
@pytest.mark.parametrize('reverse', [False, True])
def test_documented_revision_wins_without_coalescing_or_order_dependence(values, reverse):
    source=versions(values)
    if reverse: source=source.iloc[::-1]
    result=resolve_financial_source_versions(source, ['id'], 'update_flag', 'update_time')
    assert len(result)==1 and 'update_flag' not in result
    if values[1] is None: assert pd.isna(result.iloc[0]['value'])
    else: assert result.iloc[0]['value']==values[1]
    assert {v['update_flag'] for v in result.attrs['received_source_versions']}=={'0','1'}


@pytest.mark.parametrize('flags', [('1','1'), ('0','0'), ('0',None), ('0','unknown')])
def test_ambiguous_revision_is_rejected(flags):
    with pytest.raises(ValueError):
        resolve_financial_source_versions(versions(flags=flags), ['id'], 'update_flag', 'update_time')


def test_revision_flag_does_not_merge_different_report_identity():
    frame=versions();frame.loc[1,'ann_date']='20261021'
    with pytest.raises(ValueError, match='identity_conflict'):
        resolve_financial_source_versions(frame,['id'],'update_flag','update_time')


@pytest.mark.asyncio
async def test_financial_save_passes_retained_versions_to_atomic_writer():
    save=AsyncMock(return_value=1)
    task=SimpleNamespace(primary_keys=['id'],reject_conflicting_primary_keys=True,
        financial_revision_flag='update_flag',timestamp_column_name='update_time',
        logger=logging.getLogger('test'),_save_to_database=save,
        save_batch_size=1000,default_save_batch_size=1000,allow_partial_batch_save=False,table_name='test')
    await BaseTask._save_data(task,versions(),ensure_table=False)
    frame=save.call_args.args[0]
    assert len(frame)==1 and len(frame.attrs['received_source_versions'])==2


@pytest.mark.asyncio
async def test_partial_save_keeps_revision_evidence_atomic_on_retry():
    source = versions()
    other = source.iloc[[0]].assign(id=2)
    raw = pd.concat([source, other], ignore_index=True)
    resolved = resolve_financial_source_versions(raw, ['id'], 'update_flag', 'update_time')
    for frame in [raw, resolved]:
        save = AsyncMock(return_value=2)
        task = SimpleNamespace(
            primary_keys=['id'], reject_conflicting_primary_keys=True, table_name='test',
            financial_revision_flag='update_flag', timestamp_column_name='update_time',
            logger=logging.getLogger('test'), _save_to_database=save,
            save_batch_size=1, default_save_batch_size=1, allow_partial_batch_save=True,
        )
        await BaseTask._save_data(task, frame, ensure_table=False)
        save.assert_awaited_once()
        written = save.await_args.args[0]
        assert set(written.id) == {1, 2}
        assert written.attrs['received_source_versions'] == resolved.attrs['received_source_versions']


@pytest.mark.asyncio
async def test_financial_save_does_not_copy_archive_for_each_column(monkeypatch):
    from alphahome.common import financial_source_versions as module
    class Archive(list):
        def __deepcopy__(self, memo):
            raise AssertionError('archive copied during dataframe operations')
    archive=Archive([{'id':1,'update_flag':'0'},{'id':1,'update_flag':'1'}])
    def resolve(*args, **kwargs):
        frame=pd.DataFrame({'id':[1],'value':[100.]})
        frame.attrs['received_source_versions']=archive
        return frame
    monkeypatch.setattr(module,'resolve_financial_source_versions',resolve)
    save=AsyncMock(return_value=1)
    task=SimpleNamespace(primary_keys=['id'],reject_conflicting_primary_keys=True,
        financial_revision_flag='update_flag',timestamp_column_name='update_time',
        logger=logging.getLogger('test'),_save_to_database=save,
        save_batch_size=1000,default_save_batch_size=1000,allow_partial_batch_save=False,table_name='test')
    original=versions()
    await BaseTask._save_data(task,original,ensure_table=False)
    assert save.call_args.args[0].attrs['received_source_versions'] is archive
    assert original.attrs=={} and len(original)==2


def rule(task, name):
    return next(check for check,label in task.validations if name in label)


def test_dividend_dates_distinguish_a_and_b_shares():
    frame=pd.DataFrame({'ts_code':['200581.SZ','900905.SH','000581.SZ','600905.SH','200581.SZ'],
        'record_date':pd.to_datetime(['20261016']*5),
        'ex_date':pd.to_datetime(['20261014','20261014','20261014','20261019','20261019'])})
    assert rule(TushareStockDividendTask,'A/B股')(frame).tolist()==[True,True,False,True,False]


def test_dividend_dates_recognize_zhaogang_b_and_keep_a_share_order():
    frame=pd.DataFrame({'ts_code':['201872.SZ','001872.SZ','201872.SZ'],
        'record_date':pd.to_datetime(['20261110','20261110','20261105']),
        'ex_date':pd.to_datetime(['20261106']*3)})
    assert rule(TushareStockDividendTask,'A/B股')(frame).tolist()==[True,False,False]


def test_roe_has_no_arbitrary_percentage_limit_but_infinity_is_invalid():
    frame=pd.DataFrame({'roe':[-220.87,2114.4,None,float('inf'),float('-inf')]})
    assert rule(TushareStockReportRcTask,'ROE')(frame).tolist()==[True,True,True,False,False]


def test_unpublished_volume_stays_null_and_negative_volume_is_rejected():
    frame=pd.DataFrame({'volume':[None,0,12,-1]})
    assert rule(TushareStockThsDailyTask,'成交量')(frame).tolist()==[True,True,True,False]
    assert pd.isna(frame.loc[0,'volume'])


def test_exchange_correction_requires_explicit_policy_and_retains_evidence():
    source=pd.DataFrame([('159713.SZ','20260930',51475.51)],columns=['ts_code','trade_date','fd_share'])
    reference=source.copy();reference['fd_share']=51825.51
    days=pd.to_datetime(['20260929','20260930','20261008'])
    with pytest.raises(ValueError,match='value_unmatched'):
        reconcile_share_dates(source,reference,days,'20260930','20260930')
    result=reconcile_share_dates(source,reference,days,'20260930','20260930',allow_exchange_value_corrections=True)
    assert str(result.iloc[0].fd_share)=='51825.51'
    assert result.attrs['exchange_value_corrections'][0]['supplier_candidates']=={'2026-09-30':'51475.51'}
    with pytest.raises(ValueError,match='reference_missing'):
        reconcile_share_dates(source,reference.iloc[:0],days,'20260930','20260930',allow_exchange_value_corrections=True)
