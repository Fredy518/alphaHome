import pandas as pd
import pytest

from alphahome.common.financial_source_versions import (
    financial_payload_hash, resolve_financial_source_versions,
)
from alphahome.common import financial_version_evidence
from alphahome.fetchers.tasks.fund.szse_share_reference import reconcile_share_dates


def candidates():
    return pd.DataFrame({'ts_code': ['600621.SH'] * 2,
                         'end_date': pd.to_datetime(['2026-09-30'] * 2),
                         'f_ann_date': pd.to_datetime(['2026-10-30'] * 2),
                         'ann_date': pd.to_datetime(['2026-10-30'] * 2),
                         'report_type': [1, 1], 'comp_type': [1, 4],
                         'value': [None, 12.34], 'update_flag': ['1', '0']})


def install_evidence(monkeypatch, frame):
    record = {'source_table': 'tushare.fina_income',
              'business_key': {'ts_code': '600621.SH', 'end_date': '2026-09-30',
                               'f_ann_date': '2026-10-30'},
              'received_payload_hashes': list(frame.apply(financial_payload_hash, axis=1)),
              'selected_payload_hash': financial_payload_hash(frame.iloc[1]),
              'report_url': 'https://example.test/issuer.pdf'}
    monkeypatch.setattr(financial_version_evidence, 'RESOLUTIONS', [record])


def resolve(frame, source='tushare.fina_income'):
    return resolve_financial_source_versions(frame, ['ts_code', 'end_date', 'f_ann_date'],
                                            'update_flag', 'update_time', source)


def test_exact_document_selection_is_order_independent_and_archives_both(monkeypatch):
    frame = candidates()
    install_evidence(monkeypatch, frame)
    for data in [frame, frame.iloc[::-1]]:
        result = resolve(data)
        assert result.iloc[0]['comp_type'] == 4
        assert result.iloc[0]['value'] == 12.34
        versions = result.attrs['received_source_versions']
        assert len(versions) == 2
        assert all(v['_resolution_policy'] == 'issuer_report_exact_payload_v1' for v in versions)
        assert all(v['_resolution_evidence']['report_url'] for v in versions)


@pytest.mark.parametrize('change', ['value', 'identity', 'table', 'field', 'flag'])
def test_unreviewed_payload_change_does_not_inherit_an_override(monkeypatch, change):
    frame = candidates()
    install_evidence(monkeypatch, frame)
    source = 'tushare.fina_income'
    if change == 'value': frame.loc[1, 'value'] = 13.34
    if change == 'identity': frame.loc[:, 'ts_code'] = '600622.SH'
    if change == 'table': source = 'tushare.fina_cashflow'
    if change == 'field': frame['new_field'] = 1
    if change == 'flag': frame.loc[0, 'update_flag'] = '0'
    with pytest.raises(ValueError, match='identity_conflict'):
        resolve(frame, source)


def test_exchange_missing_observation_requires_explicit_policy_and_dated_row():
    source = pd.DataFrame({'ts_code': ['159902.SZ'], 'trade_date': ['20261026'],
                           'fd_share': [7346.08]})
    reference = pd.DataFrame({'ts_code': ['159902.SZ'], 'trade_date': ['20261021'],
                              'fd_share': [7300.00]})
    days = pd.to_datetime(['20261020', '20261021', '20261022', '20261023', '20261026'])
    with pytest.raises(ValueError, match='value_unmatched'):
        reconcile_share_dates(source, reference, days, '20261021', '20261022',
                              allow_exchange_value_corrections=True)
    result = reconcile_share_dates(source, reference, days, '20261021', '20261022',
                                   allow_exchange_missing_rows=True)
    assert len(result) == 1 and float(result.iloc[0].fd_share) == 7300
    assert str(result.iloc[0].trade_date.date()) == '2026-10-21'
    assert len(result.attrs['exchange_missing_rows_recovered']) == 1
    # No carry-forward is created for the unreported October 22.
    assert pd.Timestamp('2026-10-22') not in set(result.trade_date)
