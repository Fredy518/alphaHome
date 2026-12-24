"""Check the deployed monthly view against the frozen plan and the Wind receipts. Read-only."""
from monthly import D, read, query, guard, write, now
from collections import Counter, defaultdict
from datetime import datetime
from math import isclose
import csv
import hashlib

plan=read(D/'plan.json')
inputs={tuple(k): v[0] for k,v in plan['cached']}
for batch in D.glob('*.sent'):
    for r in read(batch.with_suffix('.json')):
        if r['ok']:
            k=tuple(r['key'])
            guard(k not in inputs, k)
            inputs[k]=r['value']
rows=query("""SELECT profile,month_end,obs_date,code,field,value,unit,observed_at,source
              FROM wind.monthly_history WHERE month_end<='2026-11-30'
              ORDER BY profile,month_end,code,field""")
monthly={}
grouped=defaultdict(list)
seen=set()
stack=[]
for g,m,d,c,f,v,u,t,s in rows:
    guard((g,m,c,f) not in seen and (d.year,d.month)==(m.year,m.month),[g,m,d,c,f])
    seen.add((g,m,c,f))
    grouped[g,c,f].append(12*m.year+m.month)
    key=(g,str(d),c,f)
    if f=='ftm_pe':
        pe,y,n=[inputs[g,str(d),c,name] for name in ('estpe_fy1','west_netprofit_fy1','west_netprofit_ftm')]
        guard(s=='local' and isclose(pe*(y/n),v,rel_tol=1e-12),key)
    elif g=='nanhua' and m.year>=2024:
        stack.append((d,v))
    else:
        guard(s=='WSS' and t is not None and v==inputs[key],key)
        monthly[key]=v
guard(len(seen)==2561 and monthly==inputs and len(stack)==35,'totals')
guard(len(grouped)==19,'series')
for (g,c,f),seq in grouped.items():
    first={'bond_risk':2014,'ftm':2021,'nanhua':2014,'global_value':2010}[g]
    guard(seq==list(range(12*first+1,12*2026+12)),(g,c,f))
guard(query("""select count(*) from wind.index_ftm_monthly_request
               union all select count(*) from wind.p0_request""")==[(0,),(0,)],'unintended requests')
rows_check=query("""select max(cal_date) filter(where is_open=1),count(distinct cal_date)
    from rawdata.others_calendar where exchange='SSE' and cal_date between '20261201' and '20261231'""")
detail=query("""select profile, count(*),count(distinct month_end),count(distinct (code,field)),
            min(obs_date),max(obs_date),count(*) filter(where observed_at is null)
            from wind.monthly_history where month_end<='20261130' group by 1 order by 1""")
out=D/'Wind月末历史_截至202611.csv'
with out.open('x',encoding='utf-8-sig',newline='') as fp:
    w=csv.writer(fp)
    w.writerow(['profile','month_end','obs_date','code','field','value','unit','observed_at','source'])
    w.writerows(rows)
summary=dict(as_of=now(),totals=detail,calendar=rows_check,series=len(grouped),points=len(rows),
    source_values=len(monthly),derived=sum(r[4]=='ftm_pe' for r in rows),prior_daily=len(stack),
    csv=out.name,sha256=hashlib.sha256(out.read_bytes()).hexdigest(),missing_inside_range=0,
    duplicate_keys=0,provider_requests_from_recurring_tasks=0)
write(D/'independent_audit.json',summary)
print(summary)
