#!/usr/bin/env python3
"""usage: disorder_profile.py STREAM.jsonl OUT.json [--parts 4] [--lateness-s 0,60,600,3600,86400] [--bucket-s 86400]"""
import argparse, json, sys, time
import numpy as np

ap = argparse.ArgumentParser(); ap.add_argument("stream"); ap.add_argument("out")
ap.add_argument("--parts", type=int, default=4); ap.add_argument("--lateness-s", default="0,60,600,3600,86400")
ap.add_argument("--bucket-s", type=int, default=86400)
a = ap.parse_args()
DAY = 86_400_000; DELAY = 4000; AT = 150_000_000
_D = {}

def ms(s):
    d = _D.get(s[:10])
    if d is None:
        import datetime
        d = _D[s[:10]] = (datetime.date(int(s[:4]), int(s[5:7]), int(s[8:10])) - datetime.date(1970, 1, 1)).days * DAY
    w, _, f = s[11:].partition(".")
    return d + (int(w[:2]) * 3600 + int(w[3:5]) * 60 + int(w[6:8])) * 1000 + int((f + "000")[:3])

t0 = time.time()
NULLZ = -(1 << 40)
cols = {c: [] for c in "PKTZ"}

def parse(f, size=4_000_000):
    P, K, T, Z = [], [], [], []
    for l in f:
        tab = l.index("\t"); P.append(int(l[:tab])); i = l.rindex('"dateTime":"') + 12; T.append(ms(l[i:i + 23].split('"')[0]))
        if l[tab + 15] == "0":
            K.append(0); j = l.index('"pu_zone":') + 10; e = l.index(",", j); z = l[j:e]; Z.append(NULLZ if z == "null" else int(z))
        else:
            K.append(1); Z.append(0)
        if len(T) == size:
            break
    return P, K, T, Z

with open(a.stream) as f:
    while True:
        ch = parse(f)
        if not ch[2]:
            break
        for c, v, ty in zip("PKTZ", ch, (np.int8, np.int8, np.int64, np.int64)):
            cols[c].append(np.array(v, ty))
P, K, T, Z = (np.concatenate(cols[c]) for c in "PKTZ"); del cols
n = len(T); parse_s = round(time.time() - t0)
lo = np.iinfo(np.int64).min // 4
W = np.full(n, np.iinfo(np.int64).max, np.int64)
for p in range(a.parts):
    m = np.where(P == p, T, lo); m = np.maximum.accumulate(m)
    prev = np.empty(n, np.int64); prev[0] = lo; prev[1:] = m[:-1]
    np.minimum(W, prev, out=W)
W = np.where(W <= lo, lo, W - DELAY)
B = a.bucket_s * 1000
pk = np.nonzero(K == 0)[0]; tp, zp, wp = T[pk], Z[pk], W[pk]; day = np.floor_divide(tp, B); cal_day = np.floor_divide(tp, DAY)
rep = {"stream": a.stream, "events": int(n), "pickups": int(len(pk)), "parse_s": parse_s,
       "pickups_ahead_of_W": int(np.sum(tp > wp)),
       "pickup_lag_behind_W_s_quantiles": {q: float(np.quantile((wp - tp) / 1000, q)) for q in (0.5, 0.9, 0.99, 0.999, 0.9999)},
       "W_jumps_over_1h": int(np.sum(np.diff(W[W > lo]) > 3_600_000)), "per_L": {}}
g = day * (1 << 41) + (zp - NULLZ)
_, first = np.unique(g, return_index=True)
at = min(AT, n) - 1; pos_at = np.searchsorted(pk, at, side="right")
rep["stock_groups"] = {"at_150M_or_end": int(np.sum(first < pos_at)), "end": int(len(first))}
per_day = {}
for Ls in [int(x) for x in a.lateness_s.split(",")]:
    L = Ls * 1000; r = {}
    for form, aside in (("generic", tp <= wp - L), ("closed", (day + 1) * B - 1 <= wp - L)):
        adm = ~aside
        ga = g[adm]; ia = pk[adm]
        u, fi = np.unique(ga, return_index=True)
        start = ia[fi]; d_u = np.floor_divide(u, 1 << 41)
        end = np.searchsorted(W, (d_u + 1) * B - 1 + L, side="left")
        ev = np.concatenate([np.stack([start, np.ones_like(start)], 1), np.stack([end, -np.ones_like(end)], 1)])
        ev = ev[np.lexsort((ev[:, 1], ev[:, 0]))]; live = np.cumsum(ev[:, 1])
        live_at = int(live[np.searchsorted(ev[:, 0], at, side="right") - 1]) if len(ev) else 0
        sd, sc = np.unique(cal_day[aside], return_counts=True)
        per_day[f"L={Ls}s {form}"] = {str(np.datetime64(int(d), "D")): int(c) for d, c in zip(sd, sc)}
        r[form] = {"set_aside": int(aside.sum()), "set_aside_share": round(float(aside.mean()), 6),
                   "live_groups_at_150M_or_end": live_at, "live_groups_max": int(live.max()) if len(live) else 0}
    rep["per_L"][f"{Ls}"] = r
    print(Ls, json.dumps(r), flush=True)
rep["seconds"] = round(time.time() - t0)
json.dump({**rep, "set_aside_per_day": per_day}, open(a.out, "w"), indent=1)
print(json.dumps(rep, indent=1))
