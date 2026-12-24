import pathlib,sqlite3,json,sys,zipfile,inspect,ast
from xml.etree import ElementTree as et
from contextlib import closing
import wind_excel as wind
import wind_excel._snapshots as snapshots
from importlib.metadata import version
def fail(*a,**k):
    raise AssertionError("live request blocked")
snapshots._request=fail
assert version("wind-excel")=="0.3.0"
assert "alphahome" not in sys.modules
folder=pathlib.Path(".")
p=folder/"P0采集"
db=p/"Wind_P0.sqlite"
assert len(wind.search())==621 and len(wind.search(include_unverified=True))==917
assert len(wind.search("P0采集",include_unverified=True))==30 and len(wind.search("P0采集"))==26
print("Wheel",version("wind-excel"),wind.__file__)
data=json.loads((folder/"Wind实测目录.json").read_text(encoding="utf8"))
assert all(t["passed"] for t in data["checks"][-18:])
for r in data["rows"]:
    if not r["python"]:continue
    e=ast.parse(r["python"],mode="eval").body
    assert e.func.value.id=="wind"
    args=[ast.literal_eval(n) for n in e.args]
    kw={n.arg:ast.literal_eval(n.value) for n in e.keywords}
    inspect.signature(getattr(wind,e.func.attr)).bind(*args,**kw)
print("Catalog samples, signatures and new checks OK")
for profile,expected in [("bond_risk",12),("global_value",21),("credit_curve",4350),("macro_month",175)]:
    d=wind.read_archive(db,profile)
    print(profile,len(d),d.date.nunique(),d[d.complete].date.nunique())
    assert len(d)==expected
    for f in (p/"cache").glob(profile+"_*.json"):
        t=wind.snapshot(profile,f.stem[-10:],cache_dir=p/"cache",archive=db)
        sql=d[d.date==f.stem[-10:]]
        assert {(x.code,x.field,x.value) for x in t.itertuples()}=={(x.code,x.field,x.value) for x in sql.itertuples()}
hist=wind.snapshot("macro_month","2024-01-31",cache_dir=p/"cache",archive=db)
assert len(hist)==5 and hist.observed_at.isna().all()
try:wind.snapshot("credit_curve","2026-12-02",cache_dir=p/"cache",archive=db)
except ValueError as e:assert "Budget" in str(e)
else:raise AssertionError("should not have a saved record")
with closing(sqlite3.connect(db.resolve().as_uri()+"?mode=ro",uri=True)) as con:
    assert con.execute("pragma integrity_check").fetchone()[0]=="ok"
    assert con.execute("select count(*) from observation").fetchone()[0]==4558
    for name in ("5y","10y"):
        suffix=name[:1] if name=="5y" else "10"
        field="S0059774" if name=="5y" else "S0059776"
        assert con.execute(f"select count(*) from spread_bp join observation using(obs_date) where field=? and abs(aaa_minus_cgb_{name}-100*(value-cn{suffix}_pct))<0.0001",(field,)).fetchone()[0]==725
    for fld in ("duration","convexity"):
        print(fld,con.execute(f"select count(*),max(abs(value-cf_{fld})),min(abs(value-mv_{fld})) from observation join issuer_check using(code,obs_date) where field=?",(fld,)).fetchone())
    assert con.execute("select count(*) from macro_vintages").fetchone()[0]==35
    assert con.execute("select count(*) from macro_vintages where abs(current_value-initial_value)>0.0001").fetchone()[0]>0
    print("gov revised months",con.execute("select count(*) from macro_vintages where abs(difference)>0.0001").fetchone()[0])
with zipfile.ZipFile(folder/"Wind数据目录.xlsx") as zf:
    assert not any(k.startswith("xl/externalLinks/") for k in zf.namelist())
    ns="{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    count=0
    for k in zf.namelist():
        if k.startswith("xl/worksheets/sheet") and k.endswith("xml"):
            tab=et.fromstring(zf.read(k));count+=1
            assert not tab.findall(".//"+ns+"c[@t='e']"),k
            assert all(len(tab.findall(ns+x))<=1 for x in ["hyperlinks","printOptions","pageMargins","pageSetup"])
            assert all(len(v.findall(ns+"pane"))<=1 for v in tab.iter(ns+"sheetView"))
            flist=[x.text or "" for x in tab.iter(ns+"f")]
            assert not any(word in f.upper() for f in flist for word in ("WSS(","WSD(","EDB(","WSET(","RTD(","WSI("))
            if k=="xl/worksheets/sheet1.xml":
                assert len(tab.findall(".//"+ns+"row"))==918 and not flist
    print("XLSX verified",count,"sheets, no live formulas")
print("Independent acceptance passed")
