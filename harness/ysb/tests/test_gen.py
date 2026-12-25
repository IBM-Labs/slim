#!/usr/bin/env python3
"""usage: test_gen.py [N]   (N events for the distribution checks, default 2,000,000)"""
import collections, json, math, random, re, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import ysbgen as g

N = int(sys.argv[1]) if len(sys.argv) > 1 else 2_000_000
fails, rep = [], {}
UU = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
ids = g.CAMPAIGNS + g.ADS + g.USERS + g.PAGES
rep["ids"] = len(ids)
if len(set(ids)) != len(ids): fails.append("ids not distinct")
if not all(UU.match(x) for x in ids): fails.append("an id is not a version-4 UUID")
per = collections.Counter(g.CAMPAIGN_OF.values())
if len(g.ADS) != 1000 or len(per) != 100 or set(per.values()) != {10}: fails.append(f"campaign map: {len(g.ADS)} ads, {len(per)} campaigns")
(cb, adb) = g.TABLES["B"]
if len(set(cb) | set(adb)) != 1100 or set(cb + adb) & set(g.CAMPAIGNS + g.ADS + g.USERS + g.PAGES): fails.append("table B ids not distinct from A")
if not all(UU.match(x) for x in cb + adb): fails.append("a table-B id is not a version-4 UUID")
mb = g.campaign_of("B")
if len(mb) != 1000 or set(collections.Counter(mb.values()).values()) != {10}: fails.append("table B layout")
la, lb = g.chunk(0, 500, 4, 0).splitlines(), g.chunk(0, 500, 4, 0, table="B").splitlines()
ia = {a: i for i, a in enumerate(g.ADS)}; ib = {a: i for i, a in enumerate(adb)}
for x, y in zip(la, lb):
    ex, ey = json.loads(x.split("\t")[1]), json.loads(y.split("\t")[1])
    if ia[ex["ad_id"]] != ib[ey["ad_id"]] or {**ex, "ad_id": 0} != {**ey, "ad_id": 0}:
        fails.append("table B stream differs from table A's in more than the ad ids"); break
if g.chunk(4_294_967_000, 64, 4, 0, table="B").splitlines() != [f"{k % 4}\t{g.line(k, 'B')}" for k in range(4_294_967_000, 4_294_967_064)]:
    fails.append("table-B chunk != line")
rep["tables"] = {"A": [len(g.CAMPAIGNS), len(g.ADS)], "B": [len(cb), len(adb)], "common_ids": len(set(cb + adb) & set(g.CAMPAIGNS + g.ADS))}
for first in (0, 99_999_950, 4_294_967_000, 219_999_990):
    got = g.chunk(first, 64, 4, first).splitlines()
    want = [f"{(k - first) % 4}\t{g.line(k)}" for k in range(first, first + 64)]
    if got != want: fails.append(f"chunk != line at {first}")
if g.np is not None:
    g._PURE = True
    pure = g.chunk(4_294_966_000, 3000, 24, 0)
    g._PURE = False
    if pure != g.chunk(4_294_966_000, 3000, 24, 0): fails.append("pure-Python chunk != numpy chunk")
    rep["pure_python_equals_numpy"] = not any("pure" in f for f in fails)
e = json.loads(g.line(12345))
if list(e) != ["user_id", "page_id", "ad_id", "ad_type", "event_type", "event_time", "ip_address"]: fails.append("field order")
if e != g.event(12345): fails.append("event(k) != json(line(k))")
if not all(isinstance(v, str) for v in e.values()) or not e["event_time"].isdigit(): fails.append("value types")
if g.event_time(0) != g.T0_MS or g.event_time(100) != g.T0_MS + 1 or g.event_time(10**6) != g.T0_MS + 10_000: fails.append("event_time rate")
cnt = {k: collections.Counter() for k in ("user_id", "page_id", "ad_id", "ad_type", "event_type")}
last, back = {}, 0
for l in g.chunk(0, N, 24, 0).splitlines():
    p, j = l.split("\t", 1); x = json.loads(j)
    for k in cnt: cnt[k][x[k]] += 1
    t = int(x["event_time"])
    if t < last.get(p, t): back += 1
    last[p] = t
if back: fails.append(f"{back} records behind their partition's newest")
for k, c in cnt.items():
    m = {"user_id": 100, "page_id": 100, "ad_id": 1000, "ad_type": 5, "event_type": 3}[k]
    exp = N / m; chi = sum((v - exp) ** 2 / exp for v in c.values()) + (m - len(c)) * exp
    z = (chi - (m - 1)) / math.sqrt(2 * (m - 1))
    rep[k] = {"values": len(c), "chi2": round(chi, 1), "dof": m - 1, "z": round(z, 2)}
    if len(c) != m or abs(z) > 6: fails.append(f"{k} not uniform: {rep[k]}")
rep["views_share"] = round(cnt["event_type"]["view"] / N, 4)
vc = collections.Counter()
for l in g.chunk(0, min(N, 600_000), 1, 0).splitlines():
    x = json.loads(l.split("\t", 1)[1])
    if x["event_type"] == "view": vc[x["ad_id"]] += 1
nv = sum(vc.values()); exp = nv / 1000; chi = sum((vc[a] - exp) ** 2 / exp for a in g.ADS); z = (chi - 999) / math.sqrt(2 * 999)
rep["views_per_ad"] = {"views": nv, "z": round(z, 2)}
if abs(z) > 6: fails.append(f"views per ad not uniform: z {z:.1f}")
s = []
import io
b = io.StringIO(); g.sample(8000, 8, 5, b); s = b.getvalue().splitlines()
want = [f"{c}\t{g.line(c * 1000 + i)}" for c in range(8) for i in range(5)] + [f"{c}\t{g.line(c * 1000 + 995 + i)}" for c in range(8) for i in range(5)]
if s != want: fails.append("sample()")
rep["fails"] = fails
print(json.dumps(rep, indent=1))
sys.exit(1 if fails else 0)
