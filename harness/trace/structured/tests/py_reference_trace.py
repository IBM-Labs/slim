#!/usr/bin/env python3
"""usage: py_reference_trace.py QUERY STREAM.jsonl OUT.json [ROWS.jsonl]"""
import collections, hashlib, json, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib.events import ms, ts

canon = lambda v: json.dumps(v, sort_keys=True, separators=(",", ":"))
H = 3_600_000

def answer(q, path):
    pick, drop = collections.defaultdict(list), collections.defaultdict(list)
    win = collections.Counter()
    for line in open(path):
        e = json.loads(line.split("\t", 1)[1])
        if e["event_type"] == 0:
            p = e["pickup"]; pick[p["trip"]].append(p)
            win[(ms(p["dateTime"]) // H * H, p["pu_zone"])] += 1
        else:
            d = e["dropoff"]; drop[d["trip"]].append(d)
    if q == "t2":
        per = collections.defaultdict(list)
        for (w, z), n in win.items():
            per[w].append((-n, z))
        return [{"window_start": ts(w), "window_end": ts(w + H), "pu_zone": z, "num": -n}
                for w, l in per.items() for n, z in sorted(l)[:10]]
    agg = {}
    for t, ps in pick.items():
        for p in ps:
            for d in drop.get(t, ()):
                if q == "t1":
                    a = agg.setdefault(p["pu_zone"], [0, 0]); a[0] += 1; a[1] += d["fare"]
                else:
                    agg.setdefault((p["pu_zone"], p["dateTime"][:10]), set()).add(d["do_zone"])
    if q == "t1":
        return [{"pu_zone": z, "trips": a[0], "fare": a[1]} for z, a in agg.items()]
    return [{"pu_zone": z, "day": day, "do_zones": len(s)} for (z, day), s in agg.items()]

def ref(q, rows):
    keys = {"t1": ["pu_zone"], "t3": ["pu_zone", "day"]}.get(q)
    r = {"query": q, "topic": "file", "source": "py-reference-trace"}
    if keys:
        r["keys"] = keys; r["rows"] = {canon([v[k] for k in keys]): canon(v) for v in rows}
    else:
        h = [0, 0]
        for v in rows:
            d = hashlib.sha256(canon(v).encode()).digest()
            h[0] = (h[0] + int.from_bytes(d[:8], "big")) % 2**64; h[1] = (h[1] + int.from_bytes(d[8:16], "big")) % 2**64
        r["rows"] = len(rows); r["hash"] = f"{h[0]:016x}{h[1]:016x}"
    return r

if __name__ == "__main__":
    q, src, out = sys.argv[1:4]
    rows = answer(q, src)
    Path(out).write_text(json.dumps(ref(q, rows), indent=1))
    if len(sys.argv) > 4:
        Path(sys.argv[4]).write_text("".join(canon(v) + "\n" for v in rows))
    print(f"{q}: {len(rows)} rows -> {out}")
