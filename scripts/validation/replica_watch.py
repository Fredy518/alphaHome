"""Daily advisory-only probe. Never launches harvest, updates observations or changes roles."""

from pathlib import Path
from contextlib import closing
import datetime
import os
import sys
import json
import traceback
import hashlib
import base64
import zlib
from zoneinfo import ZoneInfo

D = Path(__file__).resolve().parent


def run_controller():
    if not __debug__ or len(sys.argv) != 1:
        raise RuntimeError("requires standalone, non-optimized interpreter")
    config = json.loads((D / "sites.json").read_bytes())
    root = Path(config["repo"]).resolve(strict=True)
    W = Path(config["controller"]).resolve(strict=True)
    if not root.is_dir() or not W.is_dir():
        raise RuntimeError("missing local deployment")
    sys.path[:0] = [str(D), str(root), str(W)]
    assert os.environ["COMPUTERNAME"].upper() == config["source"].upper()
    from scripts.database import alphadb_nas_mirror as m, alphadb_mirror_route as route
    from env_a import rem
    import replica_quality as rq

    tz = ZoneInfo("Asia/Shanghai")

    def now():
        return datetime.datetime.now(tz)

    def save(folder, n, d):
        p = folder / n
        t = p.with_suffix("." + str(os.getpid()) + ".temp")
        t.write_text(json.dumps(d, ensure_ascii=False, indent=2, default=str), "utf8")
        os.replace(t, p)

    def remote(day, h):
        x = rem(
            """import sys,json,os,hashlib,zlib,base64,datetime
assert os.environ['COMPUTERNAME'].upper()==machine.upper()
folder=Path(remote_folder)
assert folder.resolve()==folder and hashlib.sha256((folder/'replica_quality.py').read_bytes()).hexdigest()==sha
sys.path[:0]=[str(folder),str(R)]
from contextlib import closing
import station as st,replica_quality as rq
with closing(st.connect('main','reader',ro=True))as db:
 db.set_session(readonly=True,isolation_level='REPEATABLE READ')
 with db.cursor()as q:
  q.execute("select current_database(),inet_server_port(),current_setting('listen_addresses')")
  assert q.fetchone()==('alphadb_a_lab',54481,'127.0.0.1')
  result=rq.measure(q,datetime.date.fromisoformat(day),receiving=True)
print(json.dumps(base64.b64encode(zlib.compress(json.dumps(result).encode())).decode()))""",
            sha=h,
            day=day.isoformat(),
            machine=config["target"],
            remote_folder=config["probe_dir"],
            timeout=450,
        )
        return json.loads(zlib.decompress(base64.b64decode(x)))

    def main():
        assert __debug__ and len(sys.argv) == 1
        folder = D / "daily"
        folder.mkdir(exist_ok=True)
        ts = now()
        day = ts.date() - datetime.timedelta(days=1)
        tag = ts.strftime("%Y%m%dT%H%M%S")
        receipt = {
            "start": ts,
            "day": day,
            "status": "error",
            "auto_switch": False,
            "scores_written": 0,
        }
        try:
            sha = hashlib.sha256((D / "replica_quality.py").read_bytes()).hexdigest()
            assert sha == (D / "monitor.pin").read_text("ascii").strip()
            p = m.read(m.PROFILE)
            receipt["phase"] = "laptop"
            with closing(m.connection(p, "source")) as src, src.cursor() as q:
                ref = rq.measure(q, day, receiving=False)
                receipt["phase"] = "nas"
                with (
                    route.tunnel(p) as t,
                    closing(m.connection(t, "target")) as dst,
                    dst.cursor() as b,
                ):
                    s = m.state(b)
                    m.ensure_shapes(q, s, "source")
                    m.ensure_shapes(b, s, "target")
                    receipt["snapshot"] = s["captured"]
                    receipt["pending"] = len(m.delta.dirty(q, s)) or int(
                        m.tokens(q) != s["tokens"]
                    )
                    receipt["seq"] = m.sequences(q) == s["sequences"]
                    b.execute("select count(*) from ah_mirror.parts")
                    receipt["parts"] = b.fetchone()[0]
                    other = rq.measure(b, day, receiving=True)
            receipt["nas"] = rq.compare(ref, other)
            receipt["phase"] = "desktop"
            desk = remote(day, sha)
            receipt["desktop"] = rq.compare(ref, desk)
            receipt["phase"] = "complete"
            receipt["status"] = (
                "matched"
                if not (receipt["pending"] or receipt["parts"])
                and receipt["seq"]
                and all(receipt[x]["status"] == "matched" for x in ("desktop", "nas"))
                else "review"
            )
            save(
                folder,
                tag + "-digests.json",
                {"laptop": ref, "nas": other, "desktop": desk},
            )
        except Exception as ex:
            receipt["issue"] = [
                type(ex).__name__,
                getattr(ex, "pgcode", None),
                [
                    (Path(f.filename).name, f.lineno)
                    for f in traceback.extract_tb(ex.__traceback__)[-4:]
                ],
            ]
        finally:
            receipt["end"] = now()
            save(folder, tag + ".json", receipt)
            save(folder, "latest.json", receipt)
        print(receipt["phase"], receipt["status"], receipt.get("issue", ""))
        return {"matched": 0, "review": 2, "error": 1}[receipt["status"]]

    return main()


if __name__ == "__main__":
    sys.exit(run_controller())
