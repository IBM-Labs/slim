#!/usr/bin/env python3
"""usage: validate_dropoff.py DIR/dropoff [--event DIR] [--limit N]   -> prints a JSON report; exit 1 on a failed check"""
import argparse, hashlib, itertools, json, sys
from pathlib import Path

ap = argparse.ArgumentParser(); ap.add_argument("dir"); ap.add_argument("--event"); ap.add_argument("--limit", type=int)
a = ap.parse_args()
D = Path(a.dir); rep, bad = {}, []
months = [l.split() for l in open(D / "months.txt")]
first, trips = int(months[0][1]), sum(int(n) for _, _, n in months)
rep["trips"] = trips
_DAY = {}

def ms(s):
    d = _DAY.get(s[:10])
    if d is None:
        import datetime
        d = _DAY[s[:10]] = (datetime.date(int(s[:4]), int(s[5:7]), int(s[8:10])) - datetime.date(1970, 1, 1)).days * 86_400_000
    w, _, f = s[11:].partition(".")
    return d + (int(w[:2]) * 3600 + int(w[3:5]) * 60 + int(w[6:8])) * 1000 + int((f + "000")[:3])

def dt(line):
    i = line.rindex('"dateTime":"') + 12
    return line[i:line.index('"', i)]

def trip(line):
    i = line.index('"trip":') + 7
    j = i
    while line[j] in "-0123456789":
        j += 1
    return int(line[i:j])

def mhash(lines):
    h0 = h1 = n = 0
    for l in lines:
        d = hashlib.blake2b(l.split("\t", 1)[1].encode(), digest_size=16).digest()
        h0 = (h0 + int.from_bytes(d[:8], "big")) % 2**64; h1 = (h1 + int.from_bytes(d[8:], "big")) % 2**64; n += 1
    return n, f"{h0:016x}{h1:016x}"

seen = bytearray(trips); n = 0; last_do = None; order_bad = pair_bad = label_bad = 0; ex = []
delays = []; ahead = 0; ahead_max = 0; k = 0
with open(D / "replay.jsonl") as f:
    lines = itertools.islice(f, a.limit) if a.limit else f
    for lp in lines:
        ld = next(lines, None)
        if ld is None:
            pair_bad += 1; break
        for l in (lp, ld):
            if int(l[:l.index("\t")]) != (k // 2) % 4: label_bad += 1
            k += 1
        n += 2
        if '"event_type":0' not in lp or '"event_type":1' not in ld or trip(lp) != trip(ld):
            pair_bad += 1
            if len(ex) < 5: ex.append((lp[:120], ld[:120]))
            continue
        t = trip(lp) - first
        if not 0 <= t < trips or seen[t]:
            pair_bad += 1; continue
        seen[t] = 1
        do, pu = ms(dt(ld)), ms(dt(lp))
        if last_do is not None and max(do, pu) < last_do: order_bad += 1
        last_do = max(do, pu)
        d = do - pu
        if d < 0:
            ahead += 1; ahead_max = max(ahead_max, -d)
        if (n // 2) % 16 == 0: delays.append(d)
rep["replay"] = {"events": n, "pairs_bad": pair_bad, "order_bad": order_bad, "labels_bad": label_bad,
                 "trips_missing": (trips - sum(seen)) if not a.limit else "n/a (--limit)", "examples": ex}
if not a.limit:
    if n != 2 * trips: bad.append(f"events {n}, expected {2 * trips}")
    if sum(seen) != trips: bad.append("trips missing")
if pair_bad or order_bad or label_bad: bad.append("replay order, pairing or labels")
delays.sort()
q = lambda p: delays[min(len(delays) - 1, int(p * len(delays)))] / 1000 if delays else None
rep["disorder"] = {"pickup_delay_s_quantiles (1/16 sample)": {p: q(p) for p in (0.5, 0.9, 0.99, 0.999, 0.9999)},
                   "pickups_ahead_of_dropoff (negative trips)": ahead, "max_ahead_s": ahead_max / 1000,
                   "share_delay_over_s": {L: sum(1 for x in delays if x > (L + 4) * 1000) / max(len(delays), 1)
                                          for L in (0, 60, 600, 3600, 86400)}}
if a.event and not a.limit:
    rep["same_events"] = {"dropoff": mhash(open(D / "replay.jsonl")), "event": mhash(open(Path(a.event) / "replay.jsonl"))}
    if rep["same_events"]["dropoff"] != rep["same_events"]["event"]: bad.append("the two replays hold different events")

def prefix(name, n_lines, relabel=None, skip=0):
    p = D / name
    if not p.exists():
        return "absent"
    with open(D / "replay.jsonl") as r, open(p) as g:
        i = 0
        for i, (x, y) in enumerate(zip(itertools.islice(r, skip, skip + n_lines), g), 1):
            if relabel:
                x = f"{((i - 1) // 2) % relabel}\t{x.split(chr(9), 1)[1]}"
            if x != y:
                return f"differs at line {i}"
        rest = sum(1 for _ in g)
    want = min(n_lines, N - skip)
    return "ok" if rest == 0 and i == want else f"{i} lines, expected {want}" if i != want else f"{rest} extra lines"

if not a.limit:
    N = n; ck = sum(1 for _ in open(D / "check.jsonl")) if (D / "check.jsonl").exists() else 0
    rep["derived"] = {"check.jsonl": prefix("check.jsonl", ck), "gate.jsonl": prefix("gate.jsonl", 5_000_000),
                      "dev.jsonl": prefix("dev.jsonl", 200_000), "faultbase-4m.jsonl": prefix("faultbase-4m.jsonl", 4_000_000),
                      "gate-p24.jsonl": prefix("gate-p24.jsonl", 5_000_000, 24),
                      "sample-stream.jsonl": prefix("sample-stream.jsonl", 50_000, 24, 100_000_000) if N > 100_000_000 else "n/a"}
    bad += [f"{k}: {v}" for k, v in rep["derived"].items() if v not in ("ok", "n/a", "absent")]
rep["failed"] = bad
print(json.dumps(rep, indent=1))
sys.exit(1 if bad else 0)
