from pathlib import Path
import hashlib, json, math,sys
from datetime import date,datetime,timedelta
from zoneinfo import ZoneInfo
from contextlib import closing
from tempfile import TemporaryDirectory
from psycopg2 import connect

DIR=Path(__file__).resolve().parent
ROOT=DIR.parents[1]
sys.path.insert(0,str(ROOT))
from alphahome.common.config_manager import get_database_url
from alphahome.fetchers.sources.wind.wind_excel import _bridge,_edb
from alphahome.fetchers.sources.wind.wind_excel._inputs import formula
from alphahome.fetchers.sources.wind import shared_archive as shared

TZ=ZoneInfo('Asia/Shanghai')
def now():return datetime.now(TZ).isoformat()
def dump(path,data):
 with path.open('x',encoding='utf8') as f:
  json.dump(data,f,ensure_ascii=False,indent=2,allow_nan=False)
def read(path):return json.loads(path.read_text(encoding='utf8'))
def fetch(sql,args=()):
 with closing(connect(get_database_url())) as db:
  db.set_session(readonly=True)
  with db.cursor() as cur:
   cur.execute(sql,args)
   return cur.fetchall()

def plan():
 assert fetch('select current_database(),pg_is_in_recovery()')==[('alphadb',False)]
 assert not shared.pending_files(shared.directory(),dict(fetch('select archive_file,sha256 from wind.shared_archive')))
 sse=[d.isoformat() for d, in fetch("select cal_date from rawdata.others_calendar where exchange='SSE' and is_open=1 and cal_date between '20261201' and '20261223' order by 1")]
 assert len(sse)==17 and sse[-1]=='2026-12-23'
 assert fetch("select code,count(*) from rawdata.p1_observation where obs_date>='20261201' group by 1")==[]
 curve=sorted(shared.CURVE)
 assert fetch("select distinct obs_date::text,count(*) from rawdata.p0_observation where profile='credit_curve' and obs_date>='20261201' group by 1")==[('2026-12-18',6)]
 assert all(not list((Path.home()/'.alphahome'/'wind_p0'/'cache').glob('credit_curve_'+s+'.*')) for s in sse if s!='2026-12-18')
 jobs=fetch("""select d.code,d.field,c.obs_date::text from wind.p0_coverage c
  join wind.p0_definition d using(profile) left join wind.p0_observation o using(profile,obs_date,code,field)
  where not c.complete and c.obs_date between '20261216' and '20261218'
    and d.profile in ('bond_risk','global_value') and o.value is null order by 3,1,2""")
 assert len(jobs)==7
 for c,f,d in jobs:
  assert fetch("select count(*) from wind.p0_observation where code=%s and field=%s and obs_date='20261218'",(c,f))==[(1,)]
 batches=[]
 for name,codes,start,end in [('curve_a',curve,'2026-12-01','2026-12-17'),('curve_b',curve,'2026-12-21','2026-12-23'),('freight',['S0031550','S0000066'],'2026-12-01','2026-12-23')]:
  batches.append(dict(key=name,kind='edb',codes=codes,start=start,end=end))
 batches.append(dict(key='nanhua',kind='wsd',formulas=[formula("WSD","NH0200.NHF","close","2026-12-01","2026-12-23")]))
 batches.append(dict(key='cross',kind='wss',rows=len(jobs),cols=1,allow_blank=True,formulas=[formula("WSS",c,f,options=f'tradeDate={d}') for c,f,d in jobs]))
 return dict(sse=sse,jobs=jobs,batches=batches,targets=16*6+17+17+3+len(jobs),max_calendar_grid=6*20+2*23+23+len(jobs))

def capture(batch):
 key=batch['key']
 req={k:v for k,v in batch.items() if k not in ('key','start','end')}
 req['timeout']=95
 prefix={'edb':'WindEDB','wsd':'WindWSD','wss':'WindWSS'}[req['kind']]
 saved=DIR/f'{prefix}_gap_20261224_{key}.xlsx'
 if saved.exists(): raise RuntimeError("saved response exists")
 with TemporaryDirectory(prefix='wind-excel-') as tmp:
  folder=Path(tmp)
  dump(folder/'request.json',req)
  if req['kind']=='edb':
   _edb._request_book(folder/'request.xlsx',req['codes'],batch['start'].replace('-',''),batch['end'].replace('-',''))
  dump(DIR/f'{key}.sent',dict(at=now(),request=batch))
  _bridge._run(folder,req['timeout'])
  content=(folder/'response.xlsx').read_bytes()
  with saved.open('xb') as output:output.write(content)
  rec=dict(at=now(),file=saved.name,sha256=shared.sha(content))
  dump(DIR/f'{key}.json',rec)
  print(key,saved.name,len(content),flush=True)

if __name__=='__main__':
 info=plan()
 if len(sys.argv)==1:
  dump(DIR/'plan.json',info)
  print(info['jobs'],info['targets'],info['max_calendar_grid'])
  print(shared.sha((DIR/'plan.json').read_bytes()))
 else:
  assert sys.argv[1]==shared.sha((DIR/'plan.json').read_bytes())
  assert json.loads(json.dumps(info))==read(DIR/'plan.json')
  assert info['targets']==140 and info['max_calendar_grid']==196
  dump(DIR/'run.sent',dict(at=now(),plan_hash=sys.argv[1]))
  for b in info['batches']:capture(b)
  dump(DIR/'complete.json',dict(at=now(),batches=len(info['batches'])))
