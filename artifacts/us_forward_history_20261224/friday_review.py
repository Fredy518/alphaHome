"""Check missing Friday issue dates for the publisher's other observed A-edition convention."""

from reports import F, D, date, get, time
import csv

with (D / "results" / "FactSet_周五覆盖检查.csv").open(encoding="utf-8-sig") as f:
    entries = list(csv.DictReader(f))
for r in entries:
    if r["state"] not in ("not_retrieved", "not_tested"):
        continue
    d = date.fromisoformat(r["friday"])
    tag = "A" if r["state"] == "not_retrieved" else ""
    if (F / f"{d}_0{tag}.json").exists():
        continue
    result = get(d, 0, tag)
    print(d, tag, result.get("http"), result.get("pe_ntm"), flush=True)
    time.sleep(0.65)
