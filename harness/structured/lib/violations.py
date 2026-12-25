"""usage: python3 -m lib.violations INVARIANTS.json BASE.jsonl OUTDIR [WORK [QUERY]]   -> OUTDIR/NAME--TAG.jsonl"""
import copy, json, sys
from pathlib import Path
from .events import ms, ts
from . import invariants

NPARTS = 4
MONO_S = [1, 10, 100, 1000, 10000]
LIFE_K = [1.01, 2, 10, 100]

def _read(path):
    out = []
    for l in open(path):
        p, j = l.split("\t", 1); out.append((int(p), json.loads(j)))
    return out

SC = {"open": "auction", "open_id": "id", "follow": "bid", "follow_ref": "auction", "price": "price"}

def _ev(e):
    return invariants._ev(e)

def _bid_template(s):
    for p, e in s:
        if e.get(SC["follow"]):
            return copy.deepcopy(e)
    raise ValueError("no follower record in the stream")

def _fresh_auction(s):
    o, f = SC["open"], SC["follow"]
    return max([e[o][SC["open_id"]] for _, e in s if e.get(o)] + [e[f][SC["follow_ref"]] for _, e in s if e.get(f)]) + 10**7

def _advance(s, t_ms, aid):
    b = _bid_template(s); out = []
    for p in range(NPARTS):
        x = copy.deepcopy(b); x[SC["follow"]].update({SC["follow_ref"]: aid, SC["price"]: 1, "dateTime": ts(t_ms)}); out.append((p, x))
    return out

def _bid_for(s, aid, t_ms, part, price):
    x = _bid_template(s); x[SC["follow"]].update({SC["follow_ref"]: aid, "dateTime": ts(t_ms), SC["price"]: price}); return (part, x)

RELEVANT = set()

RELEVANT_IDS = {}
ENTITY_FIELDS = {"auction": ("auction", "id"), "person": ("bidder", "seller", "person", "id"),
                 "pickup": ("trip",), "dropoff": ("trip",)}

REF_FIELDS = {"person": [("id", ENTITY_FIELDS["person"])],
              "auction": [("id", ENTITY_FIELDS["auction"]), ("seller", ENTITY_FIELDS["person"])],
              "bid": [("auction", ENTITY_FIELDS["auction"]), ("bidder", ENTITY_FIELDS["person"])],
              "pickup": [("trip", ("trip",))], "dropoff": [("trip", ("trip",))]}

_ANSWER_KEYS = {}

def reaches_answer(e):
    k = next((k for k in REF_FIELDS if e.get(k)), None)
    if k is None:
        return False
    for f, fs in REF_FIELDS[k]:
        ids = _ANSWER_KEYS.get((k, f))
        if ids is None:
            ids = _ANSWER_KEYS[(k, f)] = frozenset().union(*[RELEVANT_IDS.get(g, set()) for g in fs])
        if e[k].get(f) in ids:
            return True
    return False

def _relevant(idx, s, ent, key):
    ids = set().union(*[RELEVANT_IDS.get(f, set()) for f in ENTITY_FIELDS.get(ent, ())]) if ENTITY_FIELDS.get(ent) else set()
    r = [i for i in idx if s[i][1][ent][key] in ids]
    return r or [i for i in idx if s[i][1][ent][key] in RELEVANT] or idx

MAX_DRAWS = 5
DELTA = invariants.DELTA_GUARD_MS
WINDOWED = {"q5", "q7", "q8", "q11", "t2"}
UNIQUE_TAGS, DIS_TAGS, LATE_TAGS = ("next", "end"), {"slight": DELTA + 1000, "gross": DELTA + 20000}, {"slight": DELTA + 11000, "gross": DELTA + 21000}

def unique(inv, s, tag, k=0):
    ent = inv["entity"]
    idx = _relevant([i for i, (_, e) in enumerate(s) if e.get(ent) and i < len(s) // 5], s, ent, invariants._id_field(ent))
    if len(idx) <= k:
        return None
    src = idx[k]; at = src if tag == "next" else len(s) - 1
    t = list(s); p = s[src][0]
    x = copy.deepcopy(s[src][1])
    if tag == "end":
        top = max(ms(_ev(e)["dateTime"]) for q, e in s if q == p)
        if ent == SC["open"] and "expires" in x[ent]:
            x[ent]["expires"] = ts(top + ms(x[ent]["expires"]) - ms(x[ent]["dateTime"]))
        x[ent]["dateTime"] = ts(top)
    t.insert(at + 1, (p, x))
    return t, x

def lifetime(inv, s):
    D, frm = inv["delta_ms"], inv.get("from", "dateTime")
    O, F = SC["open"], SC["follow"]
    ai = _relevant([i for i, (_, e) in enumerate(s) if e.get(O)], s, O, SC["open_id"])
    a = s[ai[0]][1][O]
    end = max(ms(_ev(e)["dateTime"]) for _, e in s); fresh = _fresh_auction(s)
    maxp = max([e[F][SC["price"]] for _, e in s if e.get(F)] + [0]) + 1
    out = {}
    for k in LIFE_K:
        t_ms = max(ms(a[frm]) + int(k * D) + 1, end + 1)
        late = t_ms if k != LIFE_K[0] else ms(a["dateTime"])
        t = list(s) + _advance(s, t_ms, fresh) + [_bid_for(s, a[SC["open_id"]], late, 0, maxp)]
        out[f"x{k:g}"] = t
    return out

def partner_before(inv, s):
    D = inv["delta_ms"]; fresh = _fresh_auction(s)
    O, OI, F, FR = SC["open"], SC["open_id"], SC["follow"], SC["follow_ref"]
    pos = {e[O][OI]: i for i, (_, e) in enumerate(s) if e.get(O)}
    cand = [(i, e) for i, (_, e) in enumerate(s) if e.get(F) and e[F][FR] in pos and pos[e[F][FR]] < i]
    cand = [c for c in cand if c[1][F][FR] in RELEVANT] or cand
    if not cand:
        return {}
    aid, bt = cand[0][1][F][FR], ms(cand[0][1][F]["dateTime"])
    end = max(ms(_ev(e)["dateTime"]) for _, e in s); out = {}
    for k in LIFE_K:
        t = [r for j, r in enumerate(s) if j != pos[aid]]
        t += _advance(s, max(bt + int(k * D) + 1, end + 1), fresh) + [s[pos[aid]]]
        out[f"x{k:g}"] = t
    return out

def monotone(inv, s):
    ent, key, fld = inv["entity"], inv["key"], inv["field"]
    rec = [i for i, (_, e) in enumerate(s) if e.get(ent)]
    if not rec:
        return {}
    late = rec[len(rec) // 2:]
    rel = [i for i in late if any(v in RELEVANT for v in s[i][1][ent].values() if isinstance(v, int))]
    at = (rel or late)[len(rel or late) // 2]; p, e = s[at]
    k = tuple(e[ent][f] for f in key)
    last = max(ms(x[ent][fld]) for _, x in s[:at + 1] if x.get(ent) and tuple(x[ent][f] for f in key) == k)
    maxp = max([x[SC["follow"]][SC["price"]] for _, x in s if x.get(SC["follow"])] + [0]) + 1
    out = {}
    for sec in MONO_S:
        x = copy.deepcopy(e); x[ent][fld] = ts(last - sec * 1000)
        if ent == SC["follow"]:
            x[ent][SC["price"]] = maxp
        t = list(s); t.insert(at + 1, (p, x)); out[f"m{sec}s"] = t
    return out

def late(s, behind_ms, k=0):
    F = SC["follow"]
    head = range(0, int(len(s) * 0.7))
    cand = [i for i in head if reaches_answer(s[i][1])]
    if not cand:
        rec = [i for i in head if s[i][1].get(F)]
        cand = [i for i in rec if any(v in RELEVANT for v in s[i][1][F].values() if isinstance(v, int))] or rec
    if len(cand) <= k:
        return None
    at = cand[(len(cand) // 2 + k * 7919) % len(cand)]; p, e = s[at]
    t0 = ms(_ev(e)["dateTime"])
    to = next((j for j in range(at + 1, len(s)) if s[j][0] == p and ms(_ev(s[j][1])["dateTime"]) >= t0 + behind_ms), None)
    if to is None:
        return None
    t = s[:at] + s[at + 1:to + 1] + [(p, e)] + s[to + 1:]
    return t, e, s[:at] + s[at + 1:]

def disorder(inv, s, tag, k=0):
    return late(s, DIS_TAGS[tag], k)

def window_late(inv, s, tag, k=0):
    return late(s, LATE_TAGS[tag], k)

def dense_increasing(inv, s, tag, k=0):
    ent = inv["entity"]
    ids = sorted({e[ent][invariants._id_field(ent)] for _, e in s if e.get(ent)})
    if not ids:
        return None
    a = ids[(len(ids) // 3 + 997 * k) % len(ids)]
    f = lambda v: 2 * a + 999 - v if a <= v < a + 1000 else (v + 10**7 if v >= a + 1000 else v)
    refs = {"auction": [("auction", "id"), ("bid", "auction")], "person": [("person", "id"), ("bid", "bidder"), ("auction", "seller")]}.get(ent, [(ent, invariants._id_field(ent))])
    t = []
    for p, e in s:
        y = None
        for kk, fld in refs:
            if e.get(kk) is not None:
                y = y or copy.deepcopy(e); y[kk][fld] = f(y[kk][fld])
        t.append((p, y or e))
    return t

CLOSE_TAGS = {"slight": 1000, "gross": 20000}
USER = {}

def _user_constants(work):
    out = {}
    if work:
        pf = Path(work) / "stage2/profile.json"
        if pf.exists():
            for r in json.loads(pf.read_text()):
                out.update(r.get("user_constants") or {})
        uf = Path(work) / "data/USER.json"
        if not out and uf.exists():
            out = json.loads(uf.read_text())
    return out

def _tops(s):
    top, out = {}, []
    for p, e in s:
        v = ms(_ev(e)["dateTime"]); top[p] = max(v, top.get(p, v)); out.append(top[p])
    return out

_CLOSE_CACHE = {}

def _closing(inv, s):
    key = (id(s), json.dumps(inv, sort_keys=True))
    if key not in _CLOSE_CACHE:
        e, _ = invariants.closing_times(inv, s, USER)
        first = {}
        for i, (p, ev) in enumerate(s):
            if inv["type"] == "referential_bound":
                x = ev.get(inv["parent"]); k = x.get(invariants._id_field(inv["parent"])) if x else None
            elif inv["type"] == "punctuation":
                k = ev[inv["closer"]["entity"]].get(inv["closer"]["key"]) if invariants._is_closer(inv, ev) else None
            else:
                k = invariants._member_key(inv, ev)[1]
            if k is not None and k in e and k not in first:
                first[k] = i
        _CLOSE_CACHE.clear(); _CLOSE_CACHE[key] = (e, first, _tops(s))
    return _CLOSE_CACHE[key]

def after_close(inv, s, tag, k=0):
    if tag.startswith("wait-"):
        return parent_late(inv, s, tag[5:], k)
    e, first, tops = _closing(inv, s)
    margin = CLOSE_TAGS[tag]
    head = range(0, int(len(s) * 0.6))
    last = {}
    for i, (p, _) in enumerate(s):
        last[p] = tops[i]
    cand = []
    for i in head:
        ent, kk = invariants._member_key(inv, s[i][1])
        if ent is None or kk not in e or first.get(kk) == i and inv["type"] == "punctuation":
            continue
        if last[s[i][0]] - DELTA < e[kk] + margin:
            continue
        cand.append((dict(invariants.members(inv)).get(ent) == invariants._id_field(ent), i))
    if not cand:
        return None
    pref = [i for idf, i in cand if not idf and reaches_answer(s[i][1])] or [i for idf, i in cand if reaches_answer(s[i][1])] \
        or [i for idf, i in cand if not idf] or [i for _, i in cand]
    seen, order = set(), []
    for j in range(len(pref)):
        i = pref[(len(pref) // 2 + j * 7919) % len(pref)]
        kk = invariants._member_key(inv, s[i][1])[1]
        if kk not in seen:
            seen.add(kk); order.append(i)
        if len(order) > k:
            break
    if len(order) <= k:
        return None
    src = order[k]; p, rec = s[src]
    ent, kk = invariants._member_key(inv, rec)
    lo = max(src, first.get(kk, src))
    at = next((j for j in range(lo + 1, len(s)) if s[j][0] == p and tops[j] - DELTA >= e[kk] + margin), None)
    if at is None:
        return None
    x = copy.deepcopy(rec); top = tops[at]
    if "expires" in x[ent]:
        x[ent]["expires"] = ts(top + ms(x[ent]["expires"]) - ms(x[ent]["dateTime"]))
    x[ent]["dateTime"] = ts(top)
    t = list(s); t.insert(at + 1, (p, x))
    return t, x

def parent_late(inv, s, tag, k=0):
    if inv["type"] != "referential_bound" or inv["within"].get("field", "dateTime") != "dateTime":
        return None
    B = int(USER[inv["within"]["user"]]); tops = _tops(s)
    cmin = {}
    for p, ev in s:
        x = ev.get(inv["child"])
        if x is not None:
            cmin[x[inv["ref"]]] = min(cmin.get(x[inv["ref"]], 1 << 62), ms(x["dateTime"]))
    P, idf = inv["parent"], invariants._id_field(inv["parent"])
    last = {}
    for i, (p, _) in enumerate(s):
        last[p] = tops[i]
    cand = [i for i in range(int(len(s) * 0.6)) if s[i][1].get(P) and s[i][1][P][idf] in cmin
            and last[s[i][0]] - DELTA >= cmin[s[i][1][P][idf]] + B + CLOSE_TAGS[tag]]
    cand = _relevant(cand, s, P, idf) if cand else cand
    if len(cand) <= k:
        return None
    at = cand[(len(cand) // 2 + k * 7919) % len(cand)]; p, e = s[at]
    bound = cmin[e[P][idf]] + B + CLOSE_TAGS[tag]
    to = next((j for j in range(at + 1, len(s)) if s[j][0] == p and tops[j] - DELTA >= bound), None)
    if to is None:
        return None
    t = s[:at] + s[at + 1:to + 1] + [(p, e)] + s[to + 1:]
    return t, e, s[:at] + s[at + 1:]

def _tags(inv):
    if inv["type"] == "referential_bound" and inv["within"].get("field", "dateTime") == "dateTime":
        return tuple(CLOSE_TAGS) + tuple("wait-" + x for x in CLOSE_TAGS)
    return tuple(CLOSE_TAGS)

CONFLICT_TAGS = ("conflict-next", "conflict-end")

def _is_time(v):
    return isinstance(v, str) and TIME_RE.match(v) is not None

def conflict(inv, s, tag, k=0):
    r = unique(inv, s, tag.split("-", 1)[1], k)
    if r is None:
        return None
    t, x = r
    ent = inv["entity"]; idf = invariants._id_field(ent); rec = x[ent]; src = None
    for i, (_, e) in enumerate(s):
        if e.get(ent) is not None and e[ent].get(idf) == rec[idf]:
            src = i; break
    changed = []
    for f, v in list(rec.items()):
        if f == idf or v is None or isinstance(v, (dict, list)) or _is_time(v):
            continue
        nv = next((s[i][1][ent][f] for i in range(src + 1, len(s)) if s[i][1].get(ent) is not None
                   and type(s[i][1][ent].get(f)) is type(v) and s[i][1][ent][f] != v), None)
        if nv is None:
            nv = v + 1 if isinstance(v, int) and not isinstance(v, bool) else (v + "x" if isinstance(v, str) else None)
        if nv is not None:
            rec[f] = nv; changed.append(f)
    if not changed:
        return None
    return t, x

import re
TIME_RE = re.compile(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(\.\d{1,3})?$")
DAY_MS = 86400000
DAY_UNIT_MS = 10000
DAY_LAST_MS = 5000
DAY_TAGS = {"day-slight": 1000, "day-gross": 20000}
_DAY = {}

_SHIFTED = {}

def shift_ts(v, d_ms):
    w, dot, f = v.partition(".")
    x = _SHIFTED.get((w, d_ms))
    if x is None:
        import datetime
        x = _SHIFTED[(w, d_ms)] = (datetime.datetime.strptime(w, "%Y-%m-%d %H:%M:%S")
                                   + datetime.timedelta(milliseconds=d_ms)).strftime("%Y-%m-%d %H:%M:%S")
    return x + dot + f

def shift_event(e, d_ms):
    assert d_ms % 1000 == 0
    for k in invariants.ENTITIES:
        x = e.get(k)
        if x:
            for f, v in x.items():
                if _is_time(v):
                    x[f] = shift_ts(v, d_ms)
    return e

def day_shift(s):
    t0 = min(ms(_ev(e)["dateTime"]) for _, e in s); t1 = max(ms(_ev(e)["dateTime"]) for _, e in s); span = t1 - t0
    m = (t0 // DAY_MS + 1) * DAY_MS
    if t0 + span // 10 <= m <= t0 + span * 6 // 10:
        return 0, m
    T = t0 + span // 4; M = (T + DAY_MS // 2) // DAY_MS * DAY_MS
    d = (M - T + DAY_UNIT_MS // 2) // DAY_UNIT_MS * DAY_UNIT_MS
    m = ((t0 + d) // DAY_MS + 1) * DAY_MS
    return (d, m) if m <= t1 + d else (0, None)

def _late_candidates(s, idx):
    F = SC["follow"]
    cand = [i for i in idx if reaches_answer(s[i][1])]
    if not cand:
        rec = [i for i in idx if s[i][1].get(F)]
        cand = [i for i in rec if any(v in RELEVANT for v in s[i][1][F].values() if isinstance(v, int))] or rec
    return cand

def day_late(inv, s, tag, k=0):
    M = _DAY["midnight"]; margin = DAY_TAGS[tag]; parts = {p for p, _ in s}; top = {}; at_w = None
    for j, (p, e) in enumerate(s):
        v = ms(_ev(e)["dateTime"]); top[p] = max(v, top.get(p, v))
        if len(top) == len(parts) and min(top.values()) - DELTA >= M + margin:
            at_w = j; break
    if at_w is None:
        return None
    head = [i for i in range(at_w) if M - DAY_LAST_MS <= ms(_ev(s[i][1])["dateTime"]) < M]
    cand = _late_candidates(s, head)
    if len(cand) <= k:
        return None
    at = cand[(len(cand) // 2 + k * 7919) % len(cand)]; p, e = s[at]
    to = next((j for j in range(max(at_w, at + 1), len(s)) if s[j][0] == p), None)
    if to is None:
        return None
    t = s[:at] + s[at + 1:to + 1] + [(p, e)] + s[to + 1:]
    return t, e, s[:at] + s[at + 1:]

GEN = {"disorder": disorder, "bounded_disorder": disorder, "unique": unique,
       "referential_bound": after_close, "clustered_arrival": after_close, "punctuation": after_close}
TAGS = {"disorder": tuple(DIS_TAGS), "bounded_disorder": tuple(DIS_TAGS), "unique": UNIQUE_TAGS}

def _answer_values(work, s):
    import importlib.util
    spec = importlib.util.spec_from_file_location("algebra_q", Path(work) / "stage1/algebra.py")
    m = importlib.util.module_from_spec(spec); sys.modules["algebra_q"] = m; spec.loader.exec_module(m)
    from . import algebra
    ev = []
    for p, e in s:
        e = dict(e); e["_p"] = p; ev.append(e)
    vals = set()
    for r in algebra.run(m.OPS, ev):
        for kk, v in (r.items() if isinstance(r, dict) else enumerate(r)):
            if isinstance(v, int) and not isinstance(v, bool):
                vals.add(v)
                if isinstance(kk, str):
                    RELEVANT_IDS.setdefault(kk, set()).add(v)
    return vals

def _summary(work, s):
    import importlib.util
    spec = importlib.util.spec_from_file_location("algebra_q", Path(work) / "stage1/algebra.py")
    m = importlib.util.module_from_spec(spec); sys.modules["algebra_q"] = m; spec.loader.exec_module(m)
    from . import algebra
    rows = algebra.run(m.OPS, [dict(e, _p=p) for p, e in s])
    return sorted(json.dumps(r, sort_keys=True) for r in rows)

def _state_summary(work, s):
    import hashlib
    m = sys.modules.get("algebra_q")
    if m is None:
        _summary(work, s[:1]); m = sys.modules["algebra_q"]
    from . import algebra
    ev = [dict(e, _p=p) for p, e in s]
    out = []
    for op in [o for o in m.OPS if o.stateful]:
        o, hist = algebra.histories(m.OPS, ev, op.name)
        h = 0
        for k, hs in hist.items():
            d = hashlib.sha256(json.dumps([k, o.result(hs)], sort_keys=True, default=str).encode()).digest()
            h = (h + int.from_bytes(d[:8], "big")) % 2**64
        out.append((op.name, len(hist), h))
    return out

def _violates(corr, base, t, vbase):
    out = []
    for inv in corr:
        if inv["name"] not in vbase:
            vbase[inv["name"]] = invariants.check(inv, base, NPARTS, USER)["violations"]
        if invariants.check(inv, t, NPARTS, USER)["violations"] > vbase[inv["name"]]:
            out.append(inv["name"])
    return out

def build(invs, dev, outdir, work=None, query=None):
    s = _read(dev); outdir = Path(outdir); outdir.mkdir(parents=True, exist_ok=True); made = []
    SC.clear(); SC.update(invariants.schema_of(s)); SC["price"] = "fare" if SC["follow"] == "dropoff" else "price"
    if work:
        RELEVANT.clear(); RELEVANT_IDS.clear(); _ANSWER_KEYS.clear(); RELEVANT.update(_answer_values(work, s))
    clean = _summary(work, s) if work else None
    clean_state = None
    USER.clear(); USER.update(_user_constants(work)); _CLOSE_CACHE.clear()
    base_viol = {}
    corr = [inv for inv in invs if inv.get("use") == "correctness" and inv["type"] in GEN]
    vbase = {}
    plan = [(inv, inv["type"], GEN[inv["type"]], TAGS[inv["type"]] if inv["type"] in TAGS else _tags(inv), True)
            for inv in invs if inv.get("use") == "correctness" and inv["type"] in GEN]
    plan += [(inv, inv["type"], dense_increasing, ("broken",), False) for inv in invs if inv["type"] == "dense_increasing"]
    if query in WINDOWED:
        plan.append(({"name": "window_late", "type": "window_late"}, "window_late", window_late, tuple(LATE_TAGS), True))
    plan += [(inv, "unique_conflict", conflict, CONFLICT_TAGS, True)
             for inv in invs if inv.get("use") == "correctness" and inv["type"] == "unique"]
    plan += [(inv, "day_boundary", day_late, tuple(DAY_TAGS), True)
             for inv in invs if inv.get("use") == "correctness" and inv["type"] in ("disorder", "bounded_disorder")]
    _DAY.clear()
    for inv, typ, gen, tags, must_change in plan:
        if typ == "day_boundary" and "shift_ms" not in _DAY:
            d, mid = day_shift(s); _DAY.update(shift_ms=d, midnight=mid, per_day=False, why=None)
            if mid is None:
                _DAY["why"] = "the base is too short to hold a day boundary"
            elif not work:
                _DAY["why"] = "no Stage-1 plan (WORK) to tell"
            else:
                if clean_state is None:
                    clean_state = _state_summary(work, s)
                before = clean_state
                for _, e in s:
                    shift_event(e, d)
                _CLOSE_CACHE.clear(); vbase.clear()
                clean_state = _state_summary(work, s)
                split = [f"{a[0]} {a[1]} -> {b[1]} keys" for a, b in zip(before, clean_state) if b[1] > a[1]]
                _DAY.update(per_day=bool(split), split=split,
                            why=None if split else "not kept per day: shifting the base across a midnight splits no "
                                                   "stateful operator's keys")
        if typ == "day_boundary" and not _DAY["per_day"]:
            for tag in tags:
                made.append({"invariant": inv["name"], "type": typ, "tag": tag, "discarded": [], "admitted_by": None,
                             "status": _DAY["why"]})
            continue
        for tag in tags:
            discarded, t = [], None
            admitted = None
            for k in range(MAX_DRAWS):
                r = gen(inv, s, tag, k)
                if r is None:
                    t = None; break
                t, rec, without = (r + (None,))[:3] if isinstance(r, tuple) else (r, None, None)
                if typ in ("disorder", "bounded_disorder", "unique") and invariants.check(inv, t, NPARTS)["violations"] == 0:
                    discarded.append(f"draw {k}: does not violate {inv['name']}"); t = None; continue
                if typ == "unique_conflict" and invariants.check(inv, t, NPARTS)["violations"] == 0:
                    discarded.append(f"draw {k}: does not violate {inv['name']}"); t = None; continue
                if typ == "day_boundary" and ("day", inv["name"]) not in base_viol:
                    base_viol[("day", inv["name"])] = invariants.check(inv, s, NPARTS)["violations"]
                if typ == "day_boundary" and invariants.check(inv, t, NPARTS)["violations"] <= base_viol[("day", inv["name"])]:
                    discarded.append(f"draw {k}: does not violate {inv['name']}"); t = None; continue
                if typ in invariants.CLOSING_TEMPLATES:
                    if inv["name"] not in base_viol:
                        base_viol[inv["name"]] = invariants.check(inv, s, NPARTS, USER)["violations"]
                    if invariants.check(inv, t, NPARTS, USER)["violations"] <= base_viol[inv["name"]]:
                        discarded.append(f"draw {k}: does not violate {inv['name']}"); t = None; continue
                if must_change and clean is not None and without is not None:
                    if clean_state is None:
                        clean_state = _state_summary(work, s)
                    changed = [a[0] for a, b in zip(clean_state, _state_summary(work, without)) if a != b]
                    if changed:
                        admitted = f"the state of {', '.join(changed)} depends on it"
                    else:
                        discarded.append(f"draw {k}: the query's state does not depend on the record"); t = None; continue
                elif must_change and clean is not None:
                    if rec is not None and reaches_answer(rec):
                        admitted = "key in the clean answer"
                    elif _summary(work, t) != clean:
                        admitted = "exact answer changes"
                    else:
                        if clean_state is None:
                            clean_state = _state_summary(work, s)
                        changed = [a[0] for a, b in zip(clean_state, _state_summary(work, t)) if a != b]
                        if changed:
                            admitted = f"changes the state of {', '.join(changed)}"
                        else:
                            discarded.append(f"draw {k}: reaches neither the answer nor the query's state"); t = None; continue
                break
            entry = {"invariant": inv["name"], "type": typ, "tag": tag, "discarded": discarded, "admitted_by": admitted}
            if typ == "day_boundary":
                entry.update(base_shift_ms=_DAY["shift_ms"], midnight=ts(_DAY["midnight"]), keys_split=_DAY["split"])
            if t is None:
                entry["status"] = "no answer-changing violation found"
            else:
                f = outdir / f"{inv['name']}--{tag}.jsonl"
                with open(f, "w") as o:
                    for p, e in t:
                        o.write(f"{p}\t{json.dumps(e, separators=(',', ':'))}\n")
                entry.update(status="ok", file=str(f), violates=_violates(corr, s, t, vbase))
            made.append(entry)
    return made

if __name__ == "__main__":
    invs = json.loads(Path(sys.argv[1]).read_text())
    print(json.dumps(build(invs, sys.argv[2], sys.argv[3], sys.argv[4] if len(sys.argv) > 4 else None,
                           sys.argv[5] if len(sys.argv) > 5 else None), indent=1))
