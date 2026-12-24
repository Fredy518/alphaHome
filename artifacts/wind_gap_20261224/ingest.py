"""Read the 5 sealed responses only. Does not submit Wind requests."""
from capture import DIR,ROOT,read,dump,shared,math,date,datetime,json,get_database_url,sys,hashlib
from alphahome.common.db_manager import DBManager
from openpyxl import load_workbook
from io import BytesIO
import asyncio,logging
from decimal import Decimal


def load_inputs(defs):
    info=read(DIR/'plan.json')
    assert shared.sha((DIR/'plan.json').read_bytes())=='fd932e6e5b691f0978987185e195bc8143e8c8a3fcc8f06e3351746b654fc530'
    assert read(DIR/'complete.json')['batches']==5
    packs=[]
    spot=[]
    manifest={}
    days=[date.fromisoformat(d) for d in info['sse']]
    cross_hash=None
    for batch in info['batches']:
        key=batch['key']
        req=read(DIR/(key+'.sent'))
        assert batch==req['request']
        receipt=read(DIR/(key+'.json'))
        fname=receipt['file']
        raw=shared.checked_file(DIR,fname,receipt['sha256'])
        when=datetime.fromisoformat(receipt['at'])
        assert when>datetime.fromisoformat(req['at'])
        book=load_workbook(BytesIO(raw),read_only=True,data_only=True)
        try: grid=list(book.active.values)
        finally:book.close()
        rows=[]
        zeros=0
        if batch['kind']=='edb':
            assert list(grid[5][1:])==batch['codes']
            start=date.fromisoformat(batch['start'])
            end=date.fromisoformat(batch['end'])
            assert len(grid)==9+(end-start).days+1
            for i,r in enumerate(grid[9:]):
                d=r[0].date()
                assert d.toordinal()==start.toordinal()+i
                for c,v in zip(batch['codes'],r[1:],strict=True):
                    ok=d in days and (c!='S0000066' or d.weekday()==4)
                    if not ok:
                        assert v==0
                        zeros+=1
                        continue
                    assert math.isfinite(v) and 0<v<100000 and (c not in shared.CURVE or v<10)
                    rows.append((c,d,float(v),fname))
        elif batch['kind']=='wsd':
            end=days[-1]
            for d,x in grid:
                assert math.isfinite(x) and x>0
                rows.append(('NH0200.NHF',date.fromisoformat(str(d)[:10]),float(x),fname))
            assert [r[1] for r in rows]==days
        else:
            formula_book=load_workbook(BytesIO(raw),read_only=True,data_only=False)
            try:formulas=list(formula_book.active.values)
            finally:formula_book.close()
            for (c,f,d),job,(v,),(provided,) in zip(info['jobs'],batch['formulas'],grid,formulas,strict=True):
                assert provided.replace('=[1]!','=')==job[:-1]+',"cols=1;rows=1")'
                assert math.isfinite(v) and v>0
                spot.append((c,f,date.fromisoformat(d),float(v),when))
            cross_hash=receipt['sha256']
        manifest[key]=dict(file=fname,sha256=receipt['sha256'],received_at=when.isoformat(),positive=len(rows) or len(spot),excluded_grid_zeros=zeros)
        if not rows: continue
        series={c:defs[c] for c in {r[0] for r in rows}}
        by_code={c:{d:x for k,d,x,_ in rows if k==c} for c in series}
        shared.verify_workbook(raw,series,by_code)
        packs.append(shared.Archive(fname,receipt['sha256'],end,when,{fname:receipt['sha256']},rows))
    assert [len(p.rows) for p in packs]==[78,18,20,17] and len(spot)==7 and cross_hash
    assert len({(c,d) for p in packs for c,d,x,f in p.rows})==133
    benchmarks=read(DIR/'cn_benchmark.json')
    assert len(benchmarks)==6 and {(row['date'],row['term']) for row in benchmarks}=={(d.isoformat(),k) for d in days[-3:] for k in ('5y','10y')}
    return packs,spot,benchmarks,manifest


async def apply(db,approval):
    defs=await shared.definitions(db)
    packs,spot,benchmarks,manifest=load_inputs(defs)
    async with db.pool.acquire() as conn:
        tx=conn.transaction()
        await tx.start()
        try:
            await conn.execute("SET LOCAL lock_timeout='5s'")
            await conn.execute("SET LOCAL statement_timeout='40s'")
            await conn.execute(shared.LOCK)
            ident=list(await conn.fetchrow("select current_database(),pg_is_in_recovery(),inet_server_addr()::text,inet_server_port()"))
            assert ident[:2]==['alphadb',False]
            counts=[]
            for p in packs:
                result=await shared.ingest(conn,p)
                assert not result['review']
                counts.append(result)
            spot_new=0
            for c,f,d,x,t in spot:
                if c=='CBA00601.CS':
                    ref=await conn.fetchval("select case $1::text when 'duration' then cf_duration else cf_convexity end from wind.p0_issuer_check where code=$2 and obs_date=$3",f,c,d)
                    assert abs(ref-x)<0.00001
                else:
                    assert await conn.fetchval("select close>0 from rawdata.index_global where ts_code=$1 and trade_date=$2",c.split('.')[0],d)
                spot_new+=int(bool(await conn.fetchrow("""insert into wind.p0_observation(profile,obs_date,code,field,value,unit,source,observed_at)
                  select profile,$3,code,field,$4,unit,'WSS',$5 from wind.p0_definition where code=$1 and field=$2 and api='WSS'
                  on conflict do nothing returning code""",c,f,d,x,t)))
                row=await conn.fetchrow("select value,observed_at from rawdata.p0_observation where code=$1 and field=$2 and obs_date=$3",c,f,d)
                assert abs(row['value']-x)<1e-9 and row['observed_at']==t
            cn_new=0
            for rec in benchmarks:
                d=date.fromisoformat(rec['date'])
                val=Decimal(str(rec['yield']))
                assert 0<val<5
                cn_new+=int(bool(await conn.fetchrow("""insert into akshare.macro_bond_rate(date,country,term,yield)
                    values ($1,'CN',$2,$3) on conflict do nothing returning date""",d,rec['term'],val)))
                assert await conn.fetchval("select yield from rawdata.macro_bond_rate where country='CN' and date=$1 and term=$2",d,rec['term'])==val
            spreads=await conn.fetch("select * from wind.p0_credit_spread_bp where obs_date between '20261201' and '20261223' order by obs_date")
            assert len(spreads)==17 and all(None not in tuple(r) for r in spreads)
            assert not await conn.fetchval("select count(*) from wind.p0_coverage where obs_date>='20261201' and not complete")
            assert not await conn.fetchval("select count(*) from wind.shared_review where obs_date>='20261201'")
            added=[sum(r['p0'] for r in counts),sum(r['p1'] for r in counts),spot_new,cn_new]
            assert added in ([96,37,7,6],[0,0,0,0]),added
            plan=dict(database=ident[0],wind_curves=added[0],wind_p1=added[1],wind_wss=added[2],akshare_cn=added[3],files=manifest,dec_spread_days=len(spreads),last_spreads=dict(spreads[-1]),cn_inputs=benchmarks)
            digest=shared.sha(json.dumps([ident,plan],sort_keys=True,default=str).encode())
            if approval:
                assert digest==approval
                await tx.commit()
            else:await tx.rollback()
        except BaseException:
            if conn.is_in_transaction():await tx.rollback()
            raise
        print(json.dumps(dict(**plan,plan_hash=digest,committed=bool(approval)),indent=2,default=str,ensure_ascii=False))

async def main():
    db=DBManager(get_database_url(),mode="async")
    try:
        await db.connect()
        await apply(db,sys.argv[1] if len(sys.argv)==2 else None)
    finally:await db.close()
if __name__=='__main__':
    logging.disable(logging.WARNING)
    asyncio.run(main())
