"""Publish the verified batches without making any Wind requests."""
from monthly import (
    D, ROOT, date, datetime, guard, grps, get_database_url, now, quality,
    read, sha, wind, write, defaultdict, Counter, json, sys, closing, hashlib, psycopg2,
)
from alphahome.fetchers.sources.wind.shared_archive import LOCK
from psycopg2.extras import execute_values
from math import isclose

VIEW=ROOT/'scripts/production/migrations/20261224_wind_monthly_history.sql'
ARCHIVE=D/'WindWSS_NH0200_monthly_20261224.json'
def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def assemble():
    plan=read(D/'plan.json')
    pid=sha(plan)
    guard(pid==read(D/'plan_hash.json')==read(D/'ftm_approved.json')['plan'],'plan')
    guard(sha(read(D/'pilot.json'))==read(D/'approved.json')['pilot_hash'],'pilot changes')
    needed=set(map(tuple,plan['needed']))
    target=set(map(tuple,plan['targets']))
    approved={k for k in target if k[0]!='ftm' or k[1] >= '2021-01-01'}
    found={tuple(k):(v[0],v[1],v[2]) for k,v in plan['cached']}
    guard(set(found)==target-needed and len(found)==20,'reuse')
    sent=set()
    unavailable=[]
    stats=Counter()
    paths={}
    for log in sorted(D.glob('*.sent')):
        receipt=read(log)
        path=log.with_suffix('.json')
        paths[path.name]=digest(path)
        rows=read(path)
        guard(receipt['plan']==pid and [r['key'] for r in rows]==receipt['keys'],log)
        for r in rows:
            k=tuple(r['key'])
            guard(k in needed and k not in sent,k)
            sent.add(k)
            guard(datetime.fromisoformat(receipt['at'])<=datetime.fromisoformat(r['observed_at']),k)
            if r['ok']:
                guard(k in approved and r['status']=='value' and not r['error'] and log.stem!='boundary_wsd',k)
                found[k]=(r['value'],r['observed_at'],path.name)
            else:
                guard(k not in approved and r['value'] is None and r['status']=='blank' and not r['error'],r)
                unavailable.append(k)
            stats['WSD' if log.stem=='boundary_wsd' else 'WSS']+=1
    guard(set(found)==approved and len(found)==2384,('missing',list(approved-set(found))[:4]))
    guard(len(sent)==2420 and len(unavailable)==56 and len(target-sent-set(found))==304,'budget')
    guard(all(quality(k,v) and datetime.fromisoformat(t).tzinfo and t[:10]>=k[1]
              for k,(v,t,_) in found.items()),'bounds')
    frows=[]
    input_pe=defaultdict(dict)
    p0=[]
    nh=[]
    for (g,d,c,f),(v,t,src) in sorted(found.items()):
        if g=='ftm':
            input_pe[d,c][f]=(v,t)
        elif g=='nanhua':
            nh.append(dict(date=d,code=c,field=f,value=v,observed_at=t,source=src))
        else:
            p0.append((g,d,c,f,v,t))
    for (d,c),parts in input_pe.items():
        pe,y,n=[parts[f][0] for f in grps['ftm'][1]]
        ftm=wind.ftm_pe(fy_pe=pe,fy_profit=y,ftm_profit=n)
        guard(1<ftm<300 and .25<y/n<4 and isclose(ftm,pe*y/n,rel_tol=1e-12),(d,c,ftm))
        frows.append((d,c,pe,y,n,ftm,max(t for v,t in parts.values())))
    guard((len(frows),len(p0),len(nh))==(142,1838,120),'counts')
    books={z['source']:paths[z['source']] for z in nh}
    item=dict(api='WSS',field='close',frequency='monthly',receipts=books,observations=nh)
    if not ARCHIVE.exists():
        write(ARCHIVE,item)
    guard(read(ARCHIVE)==item,'archive mismatch')
    manifest=dict(plan=pid,requested=dict(stats),successful=len(found)-20,reused=20,
                  empty=len(unavailable),empty_dates=sorted({k[1] for k in unavailable}),
                  not_requested=len(target-sent-set(found)),archive=digest(ARCHIVE),
                  sources=paths,migration=digest(VIEW),data_hash=sha([p0,nh,frows]))
    return manifest,p0,nh,frows
def check_coverage(cur):
    cur.execute("""SELECT profile, count(distinct month_end), count(*), min(obs_date),max(obs_date),
               count(*)-count(distinct (month_end,code,field)), count(*) FILTER (WHERE observed_at IS NULL)
               FROM wind.monthly_history WHERE month_end<='2026-11-30' GROUP BY 1 ORDER BY 1""")
    coverage=cur.fetchall()
    guard({g:(n,r,dups) for g,n,r,_,_,dups,_ in coverage}==
          {'ftm':(71,568,0),'bond_risk':(155,620,0),'global_value':(203,1218,0),'nanhua':(155,155,0)},coverage)
    cur.execute("""SELECT count(*) FROM wind.p0_coverage
                WHERE profile IN ('bond_risk','global_value') AND NOT complete""")
    guard(cur.fetchone()[0]==0,'incomplete')
    return coverage

def verify(cur,p0,nh,ftm,fp):
    cur.execute("""select profile,obs_date::text,code,field,value,observed_at,source,unit
                   from rawdata.p0_observation where profile in ('global_value','bond_risk')""")
    db0={tuple(z[:4]):tuple(z[4:]) for z in cur.fetchall()}
    cur.execute("select profile,code,field,unit from wind.p0_definition where api='WSS'")
    units={(g,c,f):u for g,c,f,u in cur.fetchall()}
    for g,d,c,f,v,t in p0:
        guard(db0[g,d,c,f]==(v,datetime.fromisoformat(t),'WSS',units[g,c,f]),(g,d,c,f))
    cur.execute("""select obs_date::text,value,observed_at,source,archive_sha256
                   from rawdata.p1_observation where code='NH0200.NHF' and obs_date<'2024-01-01'""")
    db1={z[0]:tuple(z[1:]) for z in cur.fetchall()}
    for z in nh:
        guard(db1[z['date']]==(z['value'],datetime.fromisoformat(z['observed_at']),'WSS',fp),z)
    cur.execute("""select trade_date::text,ts_code,estpe_fy1,west_netprofit_fy1,west_netprofit_ftm,ftm_pe,observed_at
                   from rawdata.index_ftm_monthly where trade_date<='2026-11-30'""")
    db2={(z[0],z[1]):tuple(z[2:]) for z in cur.fetchall()}
    for d,c,pe,y,n,w,t in ftm:
        guard(db2[d,c]==(pe,y,n,w,datetime.fromisoformat(t)),(d,c))
    cur.execute("""SELECT sha256, source_rows, added_p1, review_rows FROM wind.shared_archive WHERE archive_file=%s""",(ARCHIVE.name,))
    guard(cur.fetchall()==[(fp,120,120,0)],'bad archive')
    return check_coverage(cur)

def counts(cur):
    cur.execute("""select (select count(*) from wind.p0_observation),
             (select count(*) from wind.p1_observation),
             (select count(*) from wind.index_ftm_monthly),
             (select count(*) from wind.p0_request),
             (select count(*) from wind.index_ftm_monthly_request),
             (select count(*) from wind.shared_review)""")
    return cur.fetchone()

def publish(mode,expected=None):
    guard(mode in ('preview','apply','verification'),mode)
    manifest,p0,nh,ftm=assemble()
    fp=manifest['archive']
    check=mode=='verification'
    with closing(psycopg2.connect(get_database_url())) as db:
        db.set_session(isolation_level='REPEATABLE READ',readonly=check)
        with db.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout='5s'")
            cur.execute("SET LOCAL statement_timeout='40s'")
            cur.execute("""SELECT current_database(),pg_is_in_recovery(),
                to_regclass('rawdata.index_ftm_monthly') IS NOT NULL, to_regclass('wind.monthly_history') IS NOT NULL""")
            guard(cur.fetchone()==('alphadb',False,True,check),'target')
            if not check:
                cur.execute(LOCK)
            before=counts(cur)
            signature=sha([manifest,before])
            if mode=='apply':
                guard(expected==read(D/'publish_preview.json')['signature']==signature,'different input')
            if not check:
                guard(before[:3]==(20307,4902,0),before)
                cur.execute(VIEW.read_text(encoding='utf-8-sig'))
                execute_values(cur,"""INSERT INTO wind.p0_observation(profile,obs_date,code,field,value,unit,source,observed_at)
                 SELECT i.g,i.d::date,i.c,i.f,i.v::double precision,def.unit,'WSS',i.t::timestamptz
                 FROM (VALUES %s) i(g,d,c,f,v,t)
                 JOIN wind.p0_definition def ON def.profile=i.g AND def.code=i.c AND def.field=i.f AND def.api='WSS'
                 ON CONFLICT DO NOTHING""",p0,page_size=300)
                cur.execute("""INSERT INTO wind.shared_archive
                (sha256,archive_file,requested_end,observed_at,workbooks,codes,source_rows,added_p0,added_p1,review_rows)
                VALUES (%s,%s,%s,%s,%s::jsonb,%s,120,0,120,0)""",
                (fp,ARCHIVE.name,nh[-1]['date'],max(x['observed_at'] for x in nh),
                 json.dumps(read(ARCHIVE)['receipts']),['NH0200.NHF']))
                execute_values(cur,"""INSERT INTO wind.p1_observation(code,obs_date,value,source,observed_at,archive_sha256)
                 VALUES %s ON CONFLICT DO NOTHING""",[(z['code'],z['date'],z['value'],'WSS',z['observed_at'],fp) for z in nh])
                execute_values(cur,"""INSERT INTO wind.index_ftm_monthly(trade_date,ts_code,estpe_fy1,west_netprofit_fy1,west_netprofit_ftm,ftm_pe,observed_at)
                 VALUES %s ON CONFLICT DO NOTHING""",ftm)
                cur.execute('SET CONSTRAINTS ALL IMMEDIATE')
            after=counts(cur)
            guard(after[:3]==(22145,5022,142) and before[3:]==after[3:],after)
            coverage=verify(cur,p0,nh,ftm,fp)
            report=dict(manifest=manifest,signature=signature,counts_before=before,counts_after=after,
                        monthly_coverage=coverage,mode=mode,time=now())
            if mode=='apply':
                db.commit()
            else:
                db.rollback()
            dest=D/('publish_'+mode+'.json')
            if not dest.exists():
                write(dest,report)
            print(mode,signature,before,after,coverage,manifest['requested'],manifest['empty_dates'])
if __name__=='__main__':
    publish(*sys.argv[1:])
