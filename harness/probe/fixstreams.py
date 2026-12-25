#!/usr/bin/env python3
"""usage: fixstreams.py BASE WORK QUERY KIND ENT OUT.jsonl INFO.json      (ENT: auction|person for U kinds, '-' else)"""
import copy, json, os, subprocess, sys
from pathlib import Path
S = Path(os.environ.get("BS_S", "/home/ec2-user/agent-vm/workspace/bespoke-streaming/harness/structured"))
sys.path.insert(0, str(S))
from lib.events import ms, ts
from lib import invariants, violations as V

base, work, q, kind, ent, out, infof = sys.argv[1:8]
MAX = int(os.environ.get("FX_MAX", "10")); K = 5; DELTA = invariants.DELTA_GUARD_MS
rec = V._read(base)
V.SC.clear(); V.SC.update(invariants.schema_of(rec)); V.SC["price"] = "price"
ev = lambda e: next(e[k] for k in ("person", "auction", "bid") if e.get(k))
NP = len({p for p, _ in rec})
maxp = max(e["bid"]["price"] for _, e in rec if e.get("bid")); maxa = max(e["auction"]["id"] for _, e in rec if e.get("auction"))
bidt = next(copy.deepcopy(e) for _, e in rec if e.get("bid")); auct = next(copy.deepcopy(e) for _, e in rec if e.get("auction"))
dump = lambda r: f"{r[0]}\t{json.dumps(r[1], separators=(',', ':'))}"
info = {"query": q, "kind": kind, "entity": ent, "tried": []}
_REL = []
def relevant(idx):
    if not _REL:
        V.RELEVANT.clear(); V.RELEVANT_IDS.clear(); V.RELEVANT.update(V._answer_values(work, rec)); _REL.append(1)
    r = V._relevant(idx, rec, ent, invariants._id_field(ent))
    return r + [i for i in idx if i not in set(r)] if len(r) < len(idx) else r

def bid(aid, t, price, bidder=None, part=0):
    b = copy.deepcopy(bidt); b["bid"].update(auction=aid, price=price, dateTime=ts(t))
    if bidder is not None:
        b["bid"]["bidder"] = bidder
    return (part, b)

def ref(stream, name):
    p = Path(out).with_name(name); p.write_text("\n".join(dump(r) for r in stream) + "\n")
    r = Path(out).with_name(name + ".ref.json")
    subprocess.run([sys.executable, str(S / "checks/make_ref.py"), work, q, str(p), str(r)], check=True, capture_output=True)
    return r.read_text(), p

def finish(full, without, detail):
    a_full, pf = ref(full, "fx-full.jsonl"); a_wo, pw = ref(without, "fx-without.jsonl")
    eff = a_full != a_wo
    info["tried"].append(dict(detail, effective=eff))
    if eff:
        info.update(detail); json.dump(info, open(infof, "w"), indent=1); print(json.dumps(detail)[:300]); sys.exit(0)

def conflict_fields(x, src):
    r = x[ent]; idf = invariants._id_field(ent); changed = []
    for f, v in list(r.items()):
        if f == idf or v is None or isinstance(v, (dict, list)) or V._is_time(v):
            continue
        nv = next((rec[i][1][ent][f] for i in range(src + 1, len(rec)) if rec[i][1].get(ent) is not None
                   and type(rec[i][1][ent].get(f)) is type(v) and rec[i][1][ent][f] != v), None)
        if nv is not None:
            r[f] = nv; changed.append(f)
    return changed

def uses(kid, part, t):
    a = copy.deepcopy(auct); a["auction"].update(id=maxa + 1, seller=kid, category=10, dateTime=ts(t + 1), expires=ts(t + 60000))
    return [(part, a), bid(maxa + 1, t + 2, maxp + 1, bidder=kid, part=part)]

if kind == "shift-next":
    cand = [i for i, (_, e) in enumerate(rec) if e.get(ent) and i < len(rec) // 5]
    cand = relevant(cand)
    if ent == "auction":
        cand = [i for i in cand if ms(rec[i][1]["auction"]["expires"]) - ms(rec[i][1]["auction"]["dateTime"]) >= 8]
    for src in cand[:MAX]:
        p, x = rec[src][0], copy.deepcopy(rec[src][1]); kid = x[ent]["id"]
        changed = conflict_fields(x, src)
        dt = ms(x[ent]["dateTime"])
        if ent == "auction":
            ex = ms(x[ent]["expires"]); L = ex - dt; sh = L // 2
            x[ent]["dateTime"] = ts(dt + sh); x[ent]["expires"] = ts(ex + sh)
            fol = [bid(kid, ex + 1, maxp + 3, part=p), bid(kid, dt + L // 4, maxp + 2, part=p)]
        else:
            x[ent]["dateTime"] = ts(dt + 1000); fol = uses(kid, p, dt + 1000)
        full = rec[:src + 1] + [(p, x)] + fol + rec[src + 1:]
        wo = rec[:src + 1] + fol + rec[src + 1:]
        finish(full, wo, {"id": kid, "copy": dump((p, x)), "changed": changed, "followups": [dump(r) for r in fol]})
elif kind == "filter-next":
    import re
    sql = (S.parent / "sql" / f"{q}.sql").read_text()
    sql = "\n".join(l.split("--", 1)[0] for l in sql.splitlines())
    lits = {}
    for f, v in re.findall(r"\b[A-Za-z]\w*\.`?(\w+)`?\s*=\s*('[^']*'|\d+)", sql):
        lits.setdefault(f, set()).add(int(v) if v.isdigit() else v.strip("'"))
    fields = [f for f in lits if f in rec[next(i for i, (_, e) in enumerate(rec) if e.get(ent))][1][ent] and f != "id"]
    if not fields:
        print("no filter field"); sys.exit(3)
    tried = 0
    for f in fields:
        cand = relevant([i for i, (_, e) in enumerate(rec) if e.get(ent) and i < len(rec) // 5 and e[ent].get(f) in lits[f]])
        for src in cand:
            if tried >= MAX:
                break
            tried += 1
            p, x = rec[src][0], copy.deepcopy(rec[src][1]); kid = x[ent]["id"]
            nv = next((rec[i][1][ent][f] for i in range(src + 1, len(rec)) if rec[i][1].get(ent) is not None
                       and rec[i][1][ent].get(f) not in lits[f]), None)
            if nv is None:
                continue
            x[ent][f] = nv; dt = ms(x[ent]["dateTime"])
            if ent == "auction":
                ex = ms(x[ent]["expires"]); fol = [bid(kid, dt + 1 + i, maxp + 1 + i, part=p) for i in range(K) if dt + 1 + i <= ex] or [bid(kid, dt, maxp + 1, part=p)]
            else:
                fol = uses(kid, p, dt)
            full = rec[:src + 1] + [(p, x)] + fol + rec[src + 1:]
            wo = rec[:src + 1] + fol + rec[src + 1:]
            a_wo, _ = ref(wo, "fx-without.jsonl")
            if "nofol" not in info:
                info["nofol"] = ref(rec, "fx-nofollow.jsonl")[0]
            a_nofol = info.pop("nofol"); info["nofol"] = a_nofol
            detail = {"id": kid, "field": f, "value": nv, "copy": dump((p, x)), "followups": [dump(r) for r in fol]}
            info["tried"].append(dict(detail, effective=a_wo != a_nofol))
            if a_wo != a_nofol:
                ref(full, "fx-full.jsonl"); info.pop("nofol", None); info.update(detail); json.dump(info, open(infof, "w"), indent=1)
                print(json.dumps(detail)[:300]); sys.exit(0)
elif kind == "far-use":
    cand = relevant([i for i, (_, e) in enumerate(rec) if e.get(ent) and i < len(rec) // 5])
    for src in cand[:MAX]:
        p, x = rec[src][0], copy.deepcopy(rec[src][1]); kid = x[ent]["id"]
        top = max(ms(ev(e)["dateTime"]) for qq, e in rec if qq == p)
        if ent == "auction":
            x[ent]["expires"] = ts(top + ms(x[ent]["expires"]) - ms(x[ent]["dateTime"]))
            fol = [bid(kid, top + 1 + i, maxp + 1 + i, part=p) for i in range(K)]
        else:
            fol = uses(kid, p, top)
        x[ent]["dateTime"] = ts(top)
        last = max(i for i, (qq, _) in enumerate(rec) if qq == p)
        full = rec[:last + 1] + [(p, x)] + fol + rec[last + 1:]
        wo = rec[:last + 1] + fol + rec[last + 1:]
        finish(full, wo, {"id": kid, "copy": dump((p, x)), "followups": [dump(r) for r in fol]})
elif kind in ("boundary-slight", "boundary-gross", "boundary-wm-slight", "boundary-wm-gross"):
    behind = DELTA + (1000 if kind.endswith("slight") else 20000)
    t0 = min(ms(ev(e)["dateTime"]) for _, e in rec); T = (t0 + 10000 + 9999) // 10000 * 10000
    open_at = [i for i, (_, e) in enumerate(rec) if e.get("auction") and ms(e["auction"]["dateTime"]) <= T <= ms(e["auction"]["expires"])]
    for k, ai in enumerate(open_at[:MAX]):
        p, a = rec[ai]; aid = a["auction"]["id"]
        b = bid(aid, T, maxp + 1 + k, part=p)
        lo = ai + 1
        if "-wm-" in kind:
            top = {}
            for j, (pp, e) in enumerate(rec):
                v = ms(ev(e)["dateTime"]); top[pp] = max(v, top.get(pp, v))
                if len(top) == NP and min(top.values()) >= T + behind:
                    lo = max(lo, j + 1); break
        to = next((j for j in range(lo, len(rec)) if rec[j][0] == p and ms(ev(rec[j][1])["dateTime"]) >= T + behind), None)
        if to is None:
            continue
        full = rec[:to + 1] + [b] + rec[to + 1:]
        finish(full, rec, {"id": aid, "record": dump(b), "behind_ms": behind, "after": to})
elif kind.startswith("day-late-"):
    k = int(kind.rsplit("-", 1)[1])
    d, mid = V.day_shift(rec)
    if mid is None:
        print("no day boundary"); sys.exit(3)
    for _, e in rec:
        V.shift_event(e, d)
    V._DAY.update(shift_ms=d, midnight=mid)
    r = V.day_late(None, rec, "day-gross", k)
    if r is None:
        print("no candidate"); sys.exit(3)
    t, e, wo = r
    finish(t, wo, {"record": dump((0, e)), "shift_ms": d, "midnight": ts(mid), "k": k})
else:
    sys.exit(f"unknown kind {kind}")
json.dump(info, open(infof, "w"), indent=1); print("no effective candidate"); sys.exit(3)
