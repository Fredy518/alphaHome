from datetime import date,timedelta
from decimal import Decimal
from types import SimpleNamespace
import random

import pandas as pd
import pytest

from alphahome.pit.calculators.financial_indicators_calculator import FinancialIndicatorsCalculator
from alphahome.pit.disclosure import FINANCIAL_PIT_CONTRACT,PUBLIC_AVAILABILITY_BASIS


def rows(seed):
    rng=random.Random(seed)
    result=[]
    for end in pd.date_range('2023-03-31',periods=8,freq='QE'):
        # Sparse histories exercise the nearest-quarter and report-priority
        # fallback policies, including negative profits and missing operands.
        if rng.random()<0.12:continue
        r={'ts_code':'000001.SZ','end_date':end.date(),'ann_date':end.date()+timedelta(days=30),
          'balance_ann_date':end.date()+timedelta(days=35),'data_source':rng.choice(['report','express']),
          'conversion_status':rng.choice(['QTR_DIFF_RPT','QTR_DIFF_EXP','RPT_ORIG']),
          'tot_assets':Decimal('1000000'),'tot_equity':rng.choice([Decimal('100000'),Decimal('-20'),Decimal('0'),None]),
          'data_completeness':'complete','balance_sheet_lag':0,
          'pit_contract_version':FINANCIAL_PIT_CONTRACT,'availability_basis':PUBLIC_AVAILABILITY_BASIS}
        for field in ['revenue','oper_cost','n_income_attr_p','operate_profit']:
            r[field]=rng.choice([None,Decimal('0'),Decimal(str(rng.randint(-100000,1000000)))])
        result.append(r)
    return sorted(result,key=lambda r:r['end_date'],reverse=True)


@pytest.mark.parametrize('seed',range(80))
def test_batch_records_match_original_single_row_formulas(seed):
    calculator=FinancialIndicatorsCalculator(SimpleNamespace(db_manager=None))
    records=rows(seed);frame=pd.DataFrame(records);as_of=date(2026,1,1)
    for row in records:
        context=[r for r in records if r['end_date']<=row['end_date']]
        expected=calculator._calculate_single_stock_indicators('000001.SZ',as_of,frame,current_record=pd.Series(row))
        actual=calculator._calculate_validated_event_record('000001.SZ',as_of,row,context)
        assert actual==expected


@pytest.mark.parametrize('mutation',['future_income','future_balance','unverified'])
def test_batch_keeps_public_input_guards(mutation):
    calculator=FinancialIndicatorsCalculator(SimpleNamespace(db_manager=None))
    frame=pd.DataFrame(rows(3))
    if mutation=='future_income':frame.loc[0,'ann_date']=date(2027,1,1)
    elif mutation=='future_balance':frame.loc[0,'balance_ann_date']=date(2027,1,1)
    else:frame.loc[0,'pit_contract_version']='legacy'
    calculator._get_pit_data_for_calculation=lambda *args:frame
    calculator._save_indicators_batch=lambda values:pytest.fail('invalid inputs must not be saved')
    with pytest.raises(ValueError):calculator._calculate_batch_indicators('2026-01-01',['000001.SZ'],['report','express'])
