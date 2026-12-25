#!/usr/bin/env python3
"""usage: py_reference_ysb.py QUERY STREAM.jsonl CAMPAIGNS.csv OUT.json [ROWS.jsonl]"""
import collections, datetime, hashlib, json, sys

W = 10_000

def ts(m):
    d = datetime.datetime(1970, 1, 1) + datetime.timedelta(milliseconds=m)
    s = d.strftime("%Y-%m-%d %H:%M:%S"); f = f"{m % 1000:03d}".rstrip("0")
    return s + ("." + f if f else "")

def canon(v):
    return json.dumps(v, sort_keys=True, separators=(",", ":"))

def main():
    q, src, camp, out = sys.argv[1:5]
    cmap = dict(l.rstrip("\n").split(",") for l in list(open(camp))[1:])
    rows = []
    if q == "y1":
        n = collections.Counter()
        for l in open(src):
            e = json.loads(l.split("\t", 1)[1])
            if e["event_type"] == "view" and e["ad_id"] in cmap:
                n[(cmap[e["ad_id"]], int(e["event_time"]) // W * W + W)] += 1
        rows = [{"campaign_id": c, "window_end": ts(we), "cnt": k} for (c, we), k in sorted(n.items(), key=lambda x: (x[0][1], x[0][0]))]
    elif q == "y0":
        for l in open(src):
            e = json.loads(l.split("\t", 1)[1])
            if e["event_type"] == "view":
                rows.append({"ad_id": e["ad_id"], "event_time": int(e["event_time"])})
    else:
        raise SystemExit(f"unknown query {q}")
    h = [0, 0]
    for r in rows:
        d = hashlib.sha256(canon(r).encode()).digest()
        h[0] = (h[0] + int.from_bytes(d[:8], "big")) % 2**64; h[1] = (h[1] + int.from_bytes(d[8:16], "big")) % 2**64
    ref = {"query": q, "topic": src, "source": "python", "rows": len(rows), "hash": f"{h[0]:016x}{h[1]:016x}"}
    open(out, "w").write(json.dumps(ref, indent=1))
    if len(sys.argv) > 5:
        with open(sys.argv[5], "w") as o:
            o.writelines(json.dumps(r, separators=(",", ":")) + "\n" for r in rows)
    print(f"{q}: {len(rows)} rows -> {out}")

if __name__ == "__main__":
    main()
