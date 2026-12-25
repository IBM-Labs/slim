#!/usr/bin/env python3
"""usage: fixstreams_trace.py BASE WORK QUERY KIND ENT OUT.jsonl INFO.json      (ENT: pickup|dropoff for U kinds, '-' else)"""
import copy, json, os, subprocess, sys
from pathlib import Path
S = Path(os.environ.get("BS_S", "/home/ec2-user/agent-vm/workspace/bespoke-streaming/harness/trace/structured"))
sys.path.insert(0, str(S))
from lib.events import ms, ts
from lib import invariants, violations as V

base, work, q, kind, ent, out, infof = sys.argv[1:8]
MAX = int(os.environ.get("FX_MAX", "10")); DELTA = invariants.DELTA_GUARD_MS
W = V.WINDOW_MS.get("t2"); DAY = 86_400_000; DAY_LAST_MS = 5000; DAY_MARGIN = 20000
rec = V._read(base)
V.SC.clear(); V.SC.update(invariants.schema_of(rec)); V.SC["price"] = "fare"
V.TRACE, V.QUERY = True, q
V.TRIP_ZONE.clear(); V.TRIP_ZONE.update((e["pickup"]["trip"], e["pickup"]["pu_zone"]) for _, e in rec if e.get("pickup"))
V.RELEVANT.clear(); V.RELEVANT_IDS.clear(); V.RELEVANT.update(V._answer_values(work, rec))
V.USES.clear(); V.USES.update((k, V._uses(rec, k)) for k in ("pickup", "dropoff"))
ev = invariants._ev
dump = lambda r: f"{r[0]}\t{json.dumps(r[1], separators=(',', ':'))}"
NP = len({p for p, _ in rec})
tenth = ms(ev(rec[len(rec) // 10][1])["dateTime"])
info = {"query": q, "kind": kind, "entity": ent, "tried": [], "uses": dict(V.USES)}
_ANS = {}

def ref(stream, name):
    p = Path(out).with_name(name)
    if stream is rec and "base" in _ANS:
        p.write_text(_ANS["base"][1]); r = p.with_name(name + ".ref.json"); r.write_text(_ANS["base"][0]); return _ANS["base"][0]
    text = "\n".join(dump(x) for x in stream) + "\n"; p.write_text(text)
    r = Path(out).with_name(name + ".ref.json")
    subprocess.run([sys.executable, str(S / "checks/make_ref.py"), work, q, str(p), str(r)], check=True, capture_output=True)
    if stream is rec:
        _ANS["base"] = (r.read_text(), text)
    return r.read_text()

def finish(full, without, detail):
    a_full = ref(full, "fx-full.jsonl"); a_wo = ref(without, "fx-without.jsonl")
    eff = a_full != a_wo
    info["tried"].append(dict(detail, effective=eff))
    if eff:
        info.update(detail); json.dump(info, open(infof, "w"), indent=1); print(json.dumps(detail)[:300]); sys.exit(0)

TRIP_DO = {e["dropoff"]["trip"]: e["dropoff"]["do_zone"] for _, e in rec if e.get("dropoff")}
N_PU, N_DO = {}, {}
for _, e in rec:
    if e.get("pickup"):
        N_PU[e["pickup"]["pu_zone"]] = N_PU.get(e["pickup"]["pu_zone"], 0) + 1
    elif e.get("dropoff"):
        N_DO[e["dropoff"]["do_zone"]] = N_DO.get(e["dropoff"]["do_zone"], 0) + 1

def rarity(i):
    x = ev(rec[i][1]); trip = x["trip"]
    return min(N_PU.get(V.TRIP_ZONE.get(trip), 0), N_DO.get(TRIP_DO.get(trip), 0))

def alternate(a, b):
    out, seen = [], set()
    for pair in zip(a, b):
        for i in pair:
            if i not in seen:
                seen.add(i); out.append(i)
    return out + [i for i in a + b if i not in seen and not seen.add(i)]

def relevant(idx):
    r = V._relevant(idx, rec, ent, "trip")
    seen = set(r)
    r = r + [i for i in idx if i not in seen] if len(r) < len(idx) else r
    return alternate(r, sorted(r[:20000], key=rarity))

def conflict_fields(x, src):
    r = x[ent]; changed = []
    for f, v in list(r.items()):
        if f in ("trip", "dateTime") or v is None or isinstance(v, (dict, list, str, bool)):
            continue
        nv = next((rec[i][1][ent][f] for i in range(src + 1, len(rec)) if rec[i][1].get(ent) is not None
                   and type(rec[i][1][ent].get(f)) is type(v) and rec[i][1][ent][f] != v), None)
        if nv is not None:
            r[f] = nv; changed.append(f)
    return changed

if kind in ("shift-next", "far-use"):
    if ent not in ("pickup", "dropoff"):
        sys.exit(f"unknown entity {ent}")
    cand = relevant([i for i, (_, e) in enumerate(rec) if e.get(ent) and i < len(rec) // 5])
    for src in cand[:MAX]:
        p, x = rec[src][0], copy.deepcopy(rec[src][1]); kid = x[ent]["trip"]
        if kind == "shift-next":
            changed = conflict_fields(x, src)
            x[ent]["dateTime"] = ts(ms(x[ent]["dateTime"]) + 1000)
            full = rec[:src + 1] + [(p, x)] + rec[src + 1:]
            finish(full, rec, {"id": kid, "copy": dump((p, x)), "changed": changed})
        else:
            top = max(ms(ev(e)["dateTime"]) for qq, e in rec if qq == p)
            x[ent]["dateTime"] = ts(top)
            last = max(i for i, (qq, _) in enumerate(rec) if qq == p)
            full = rec[:last + 1] + [(p, x)] + rec[last + 1:]
            finish(full, rec, {"id": kid, "copy": dump((p, x))})
elif kind in ("boundary-slight", "boundary-gross", "boundary-wm-slight", "boundary-wm-gross"):
    behind = DELTA + (1000 if kind.endswith("slight") else 20000)
    T = (tenth // W + 1) * W
    maxtrip = max(ev(e)["trip"] for _, e in rec)
    pk_t = next(copy.deepcopy(e) for _, e in rec if e.get("pickup")); do_t = next(copy.deepcopy(e) for _, e in rec if e.get("dropoff"))
    hour = [i for i, (_, e) in enumerate(rec) if e.get("pickup") and T - W <= ms(e["pickup"]["dateTime"]) < T]
    ent = "pickup"; hour = relevant(hour)
    zones = list(dict.fromkeys((rec[i][0], rec[i][1]["pickup"]["pu_zone"]) for i in hour))
    lo_wm = 0
    if "-wm-" in kind:
        top = {}
        for j, (pp, e) in enumerate(rec):
            v = ms(ev(e)["dateTime"]); top[pp] = max(v, top.get(pp, v))
            if len(top) == NP and min(top.values()) >= T + behind:
                lo_wm = j + 1; break
        else:
            print("no candidate"); sys.exit(3)
    seen = set(); start = next((j for j, (_, e) in enumerate(rec) if ms(ev(e)["dateTime"]) >= T), len(rec))
    for p, z in zones:
        if z in seen or len(seen) >= MAX:
            continue
        seen.add(z); trip = maxtrip + 1 + len(seen)
        pk = copy.deepcopy(pk_t); pk["pickup"].update(trip=trip, pu_zone=z, dateTime=ts(T))
        to = next((j for j in range(max(start, lo_wm), len(rec)) if rec[j][0] == p and ms(ev(rec[j][1])["dateTime"]) >= T + behind), None)
        if to is None:
            continue
        extra = []
        if V.USES.get("dropoff"):
            dp = copy.deepcopy(do_t); dp["dropoff"].update(trip=trip, dateTime=ev(rec[to][1])["dateTime"])
            extra = [(p, dp)]
        full = rec[:to + 1] + [(p, pk)] + extra + rec[to + 1:]
        wo = rec[:to + 1] + extra + rec[to + 1:]
        finish(full, wo, {"id": trip, "record": dump((p, pk)), "followups": [dump(r) for r in extra], "behind_ms": behind, "after": to})
elif kind.startswith("day-late-"):
    k = int(kind.rsplit("-", 1)[1])
    M = (tenth // DAY + 1) * DAY; top = {}; at_w = None
    for j, (p, e) in enumerate(rec):
        v = ms(ev(e)["dateTime"]); top[p] = max(v, top.get(p, v))
        if len(top) == NP and min(top.values()) - DELTA >= M + DAY_MARGIN:
            at_w = j; break
    if at_w is None:
        print("no day boundary"); sys.exit(3)
    head = [i for i in range(at_w) if M - DAY_LAST_MS <= ms(ev(rec[i][1])["dateTime"]) < M]
    cand = [i for i in head if V.reaches_answer(rec[i][1])] or [i for i in head if any(rec[i][1].get(kk) for kk, u in V.USES.items() if u)]
    draws = list(dict.fromkeys(cand[(len(cand) // 2 + (k + 3 * c) * 7919) % len(cand)] for c in range(len(cand))))
    rare = sorted(cand, key=rarity)[k::3]
    tried = 0
    for at in alternate(draws, rare):
        if tried >= MAX:
            break
        p, e = rec[at]
        to = next((j for j in range(max(at_w, at + 1), len(rec)) if rec[j][0] == p), None)
        if to is None:
            continue
        tried += 1
        t = rec[:at] + rec[at + 1:to + 1] + [(p, e)] + rec[to + 1:]
        finish(t, rec[:at] + rec[at + 1:], {"record": dump((p, e)), "midnight": ts(M), "k": k, "after": to})
    if not cand:
        print("no candidate"); sys.exit(3)
else:
    sys.exit(f"unknown kind {kind}")
json.dump(info, open(infof, "w"), indent=1); print("no effective candidate"); sys.exit(3)
