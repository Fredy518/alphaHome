from monthly import *
from alphahome.fetchers.sources.wind.wind_excel._bridge import response
from alphahome.fetchers.sources.wind.wind_excel._quotes import _observation_date
plan=read(D/'plan.json')
ks=[k for k in plan['needed'] if k[0]=='ftm' and k[1][:7] in ('2018-12','2020-11') and k[3] in grps['ftm'][1][1:]]
sent={tuple(k) for p in D.glob('*.sent') for k in read(p)['keys']}
guard(len(ks)==8 and sha(plan)==read(D/'plan_hash.json') and not (set(map(tuple,ks)) & (sent|set(current()))),'duplicate or wrong plan')
fx=[formula("WSD",c,f,d,d) for _,d,c,f in ks]
write(D/'boundary_wsd.sent',dict(keys=ks,at=now(),plan=sha(plan),formulas=fx))
with response({'kind':'wsd','formulas':fx},180) as sh:
 raw=list(sh.values)
 write(D/'wsd_evidence.json',dict(rows=raw,at=now()))
 out=[]
 for i,k in enumerate(ks):
  data=[r[3*i:3*i+2] for r in raw if len(r)>3*i and r[3*i]!=None]
  if len(data)==1 and _observation_date(data[0][0],sh.parent.epoch).isoformat()==k[1]:
   v=data[0][1] if len(data[0])>1 else None
   status='blank' if v in ('',None) else 'value' if quality(k,v) else 'error'
  else:v,status=None,'unconfirmed'
  out.append(dict(key=k,value=v,observed_at=now(),status=status,ok=status=='value',error=''))
 write(D/'boundary_wsd.json',out)
 print(str(raw)[:600],Counter(x['status'] for x in out))
