"""One-off Wind history, separate from normal monthly updates. Fail closed on sent keys."""
from pathlib import Path
import math,hashlib,json,sys
from datetime import date,datetime
from contextlib import closing
from collections import Counter,defaultdict
from zoneinfo import ZoneInfo
import psycopg2
import psycopg2.extras
D=Path(__file__).resolve().parent
ROOT=D.parents[1]
sys.path.insert(0,str(ROOT))
from alphahome.common.config_manager import get_database_url
from alphahome.fetchers.sources.wind import wind_excel as wind
from alphahome.fetchers.sources.wind.wind_excel._inputs import formula

def now():return datetime.now(ZoneInfo("Asia/Shanghai")).isoformat()
def read(p):return json.loads(Path(p).read_text(encoding="utf-8-sig"))
def write(p,value):
 with p.open("x",encoding="utf8") as f:json.dump(value,f,ensure_ascii=False,allow_nan=False,indent=1,default=str)
def sha(value):return hashlib.sha256(json.dumps(value,sort_keys=True,default=str,ensure_ascii=False).encode()).hexdigest()
def guard(ok,why):
 if not ok:raise ValueError(str(why))
def query(sql,params=()):
 with closing(psycopg2.connect(get_database_url())) as db:
  db.set_session(readonly=True)
  with db.cursor() as cur:
   cur.execute(sql,params)
   return cur.fetchall()
grps={
 "ftm":(("000300.SH","801120.SI"),("estpe_fy1","west_netprofit_fy1","west_netprofit_ftm"),"2016-01","2026-11"),
 "global_value":(("SPX.GI","HSI.HI"),("pe_ttm","pb_lf","dividendyield2"),"2010-01","2026-11"),
 "bond_risk":(("CBA00101.CS","CBA00601.CS"),("duration","convexity"),"2014-01","2026-11"),
 "nanhua":(("NH0200.NHF",),("close",),"2014-01","2023-12")}
def quality(k,x):
 g,d,c,f=k
 if type(x) not in (float,int) or not math.isfinite(x) or x<=0: return False
 bounds={"estpe_fy1":(1,300),"west_netprofit_fy1":(1e8,3e13),"west_netprofit_ftm":(1e8,3e13),"pe_ttm":(1,300),"pb_lf":(0.05,50),"dividendyield2":(0.001,25),"duration":(0.1,50),"convexity":(0.1,2000),"close":(30,100000)}
 low,high=bounds[f]
 return low<=x<=high
def current():
 guard(query("select current_database(),pg_is_in_recovery(),to_regclass('rawdata.index_ftm_monthly') is not null")==[('alphadb',False,True)],'check database')
 vals={}
 for g,d,c,f,v,t,source in query("""select profile,obs_date::text,code,field,value,observed_at,source from rawdata.p0_observation where profile in ('global_value','bond_risk') union all
 select 'nanhua',obs_date::text,code,'close',value,observed_at,source from rawdata.p1_observation where code='NH0200.NHF'"""):
  vals[(g,d,c,f)]=[v,str(t),source]
 for d,c,pe,y,n,t in query("select trade_date::text,ts_code,estpe_fy1,west_netprofit_fy1,west_netprofit_ftm,observed_at from rawdata.index_ftm_monthly"):
  for f,v in zip(grps['ftm'][1],(pe,y,n)):vals[('ftm',d,c,f)]=[v,str(t),'wind.index_ftm_monthly']
 return vals

def make_plan():
 local=current()
 domestic=[t[0] for t in query("""select max(cal_date)::text from rawdata.others_calendar where exchange='SSE' and cal_date between '20140101' and '20261130' group by date_trunc('month',cal_date) having count(distinct cal_date)=extract(day from max(cal_date)) order by 1""".replace("max(cal_date)::text","max(cal_date) filter(where is_open=1)::text"))]
 abroad=[t[0] for t in query("""with calendar as (
 select max(a.date) as last_date from rawdata.global_exchange_sessions a join rawdata.global_exchange_sessions b using(date)
 where a.series_id='XHKG' and b.series_id='XNYS' and a.date between '20100101' and '20261130' group by date_trunc('month',a.date))
 select last_date::text from calendar join rawdata.index_global on trade_date=last_date where ts_code in ('SPX','HSI') and close>0 group by last_date having count(distinct ts_code)=2 order by 1""")]
 guard(len(domestic)==155 and len(abroad)==203,'calendars')
 targets=[(g,d,c,f) for g,(codes,fields,start,end) in grps.items() for d in (abroad if g=="global_value" else domestic) if start<=d[:7]<=end for c in codes for f in fields]
 guard(len(set(targets))==len(targets)==2744,'unexpected plan')
 catalog=ROOT/'outputs/01a2a215-ec0b-7c20-8704-ff99d48b5229/Wind实测目录.json'
 for entry in read(catalog)['rows']:
  if entry['status']!='样本可取' or entry["api"]!="WSS":continue
  c,d,f=entry['code'],entry['period'],entry['field']
  for g in grps:
   k=(g,d,c,f)
   if k not in targets or k in local:continue
   guard(entry['formula']==formula('WSS',c,f,options="tradeDate="+d),k)
   guard(quality(k,entry['sample']) and datetime.fromisoformat(entry['checked_at']).tzinfo,k)
   local[k]=[entry['sample'],entry['checked_at'],'Wind实测目录.json']
 cached=[[list(k),local[k]] for k in targets if k in local]
 needed=[k for k in targets if k not in local]
 early=[k for k in needed if k[1][:7] in {grps[k[0]][2],grps[k[0]][2][:4]+'-06'}]
 guard(len(early)==34,'pilot')
 return dict(targets=targets,cached=cached,early=early,needed=needed)

def collect(label,keys):
 keys=list(map(tuple,keys))
 plan=read(D/"plan.json")
 guard(sha(plan)==read(D/'plan_hash.json'),'frozen plan mismatch')
 guard(0<len(keys)<=200 and len(set(keys))==len(keys),'batch size')
 allowed=set(map(tuple,plan['needed']))
 sent={tuple(k) for p in D.glob('*.sent') for k in read(p)['keys']}
 guard(set(keys)<=allowed and not (set(keys)&sent) and len(sent)+len(keys)<=len(allowed),'duplicate or over budget')
 guard(not (set(current())&set(keys)),'already saved')
 if label=='pilot':guard(keys==list(map(tuple,plan['early'])),'invalid pilot')
 elif label.startswith('boundary'):
  guard(len(keys)<=30 and all(k[0]=='ftm' for k in keys),'boundary pilot')
 else:
  approved=read(D/'approved.json')['groups']
  if 'ftm' in {k[0] for k in keys}:
   dates=read(D/'ftm_approved.json')['dates']
   guard(all(k[1] in dates for k in keys if k[0]=='ftm'),'unverified FTM dates')
   approved=approved+['ftm']
  guard(set(k[0] for k in keys)<=set(approved),'unvalidated group')
 jobs=[dict(code=c,field=f,trade_date=d) for g,d,c,f in keys]
 write(D/(label+'.sent'),dict(keys=keys,at=now(),plan=sha(plan)))
 frame=wind.wss_jobs(jobs,batch_size=len(keys),timeout=180)
 ts=now()
 rows=[]
 for k,r in zip(keys,frame.to_dict('records'),strict=True):
  g,d,c,f=k
  guard((r['code'],r['field'],r['formula'])==(c,f,formula('WSS',c,f,options='tradeDate='+d)),r)
  v=r['value']
  rows.append(dict(key=k,value=v,observed_at=ts,status=r['status'],error=r['error'],ok=r['status']=='value' and quality(k,v)))
 write(D/(label+'.json'),rows)
 print(label,len(keys),'valid',sum(z['ok'] for z in rows),'invalid',str([z for z in rows if not z['ok']][:2])[:430],flush=True)
 return rows

if __name__=='__main__':
 if sys.argv[1]=='plan':
  p=make_plan(); write(D/'plan.json',p);write(D/'plan_hash.json',sha(p))
  print(len(p['needed']),len(p['cached']),Counter(k[0] for k in p['needed']),sha(p))
  print('reuse',[(k,v[2]) for k,v in p['cached']][:22])
 elif sys.argv[1]=='pilot':
  guard(read(D/'plan_hash.json')==sys.argv[2],'hash')
  collect('pilot',read(D/'plan.json')['early'])
