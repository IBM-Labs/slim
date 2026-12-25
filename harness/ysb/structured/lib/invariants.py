import math
from .events import ms

DELTA_GUARD_MS = 4000
STRETCH_FACTOR = 10
V7_TEMPLATES = ("unique", "bounded_disorder", "dense_increasing")
CLOSING_TEMPLATES = ("referential_bound", "clustered_arrival", "punctuation")
EVENT_TIME = "dateTime"

def validate(inv, entities=None, user=None):
    entities = ENTITIES if entities is None else entities
    t, nm, errs = inv.get("type"), inv.get("name"), []
    if t == "disorder":
        t = "bounded_disorder"
    if t in CLOSING_TEMPLATES:
        return _validate_closing(inv, t, nm, user or {}, entities)
    if t not in V7_TEMPLATES:
        return [f"{nm}: template '{t}' is not in the grammar ({', '.join(V7_TEMPLATES + CLOSING_TEMPLATES)})"]
    if inv.get("use") not in ("correctness", "performance"):
        errs.append(f"{nm}: 'use' must be 'correctness' or 'performance'")
    if t in ("unique", "dense_increasing") and not entities:
        errs.append(f"{nm}: '{t}' needs an entity with an id; the ad events have none (user_id, page_id and ad_id repeat "
                    "by design), so on this stream only bounded_disorder applies")
    elif t in ("unique", "dense_increasing") and inv.get("entity") not in entities:
        errs.append(f"{nm}: 'entity' must be one of {', '.join(entities)}")
    if t == "bounded_disorder" and inv.get("delta_ms") != DELTA_GUARD_MS:
        errs.append(f"{nm}: the pipeline fixes delta_ms = {DELTA_GUARD_MS} (delta_guard = the source's watermark delay)")
    if t == "dense_increasing" and inv.get("use") == "correctness":
        errs.append(f"{nm}: dense_increasing is a performance hint only; the job must stay exact without it")
    return errs

_V72_FIELDS = {"referential_bound": ("parent", "child", "ref", "within"), "clustered_arrival": ("key", "within"),
               "punctuation": ("key", "closer", "at")}
_LEARNED = ("a bound is a record field the data carries or a constant the user supplies with the query "
            "(DATA/USER.json), never a constant read off the samples")

def _numbers(x, path=""):
    if isinstance(x, bool):
        return []
    if isinstance(x, (int, float)):
        return [path or "value"]
    if isinstance(x, dict):
        return [p for k, v in x.items() for p in _numbers(v, f"{path}.{k}" if path else k)]
    if isinstance(x, list):
        return [p for i, v in enumerate(x) for p in _numbers(v, f"{path}[{i}]")]
    return []

def _validate_bound(nm, what, b, user):
    errs = []
    if not isinstance(b, dict) or not b:
        return [f"{nm}: '{what}' must be {{\"field\": F}}, {{\"field\": F, \"user\": N}} or {{\"user\": N}} ({_LEARNED})"]
    extra = sorted(set(b) - {"field", "user"})
    nums = _numbers(b)
    if nums:
        return [f"{nm}: '{what}' contains a number ({', '.join(nums)}): {_LEARNED}"]
    if extra:
        errs.append(f"{nm}: '{what}' has unknown keys {extra}; {_LEARNED}")
    f, u = b.get("field", EVENT_TIME), b.get("user")
    if not isinstance(f, str) or not f:
        errs.append(f"{nm}: '{what}.field' must name a time field of the record")
    if u is not None:
        if not isinstance(u, str):
            errs.append(f"{nm}: '{what}.user' must name a user-supplied constant")
        elif u not in user:
            errs.append(f"{nm}: '{what}.user' names '{u}', which the user did not supply with this query "
                        f"(supplied: {', '.join(sorted(user)) or 'none'})")
    elif f == EVENT_TIME:
        errs.append(f"{nm}: '{what}' is the record's event time with no user constant: a bound of zero beyond the watermark "
                    f"delay is a constant of the samples, not one the data declares; {_LEARNED}"
                    + (" (to close a key at its closing record itself, omit 'at': then nothing of the key may follow "
                       "the closing record)" if what == "at" else ""))
    return errs

def _validate_key(nm, what, k, entities=None):
    entities = entities or ENTITIES
    if not isinstance(k, dict) or not k or any(e not in entities or not isinstance(f, str) for e, f in k.items()):
        eg = '{"bid": "auction"}' if "bid" in entities else '{"dropoff": "trip"}'
        return [f"{nm}: '{what}' must map entities ({', '.join(entities)}) to their key field, e.g. {eg}"]
    return []

def _validate_closing(inv, t, nm, user, entities=None):
    entities = entities or ENTITIES
    errs = []
    if inv.get("use") not in ("correctness", "performance"):
        errs.append(f"{nm}: 'use' must be 'correctness' or 'performance'")
    allowed = {"name", "type", "use", "note", "notes", "description"} | set(_V72_FIELDS[t])
    extra = sorted(set(inv) - allowed)
    nums = [p for k, v in inv.items() if k not in ("name", "note", "notes", "description", "within", "at")
            for p in _numbers(v, k)]
    if nums:
        errs.append(f"{nm}: {t} takes no numbers ({', '.join(nums)}): {_LEARNED}")
    if extra:
        errs.append(f"{nm}: unknown fields {extra} for {t} (fields: {', '.join(_V72_FIELDS[t])})")
    if t == "referential_bound":
        for f in ("parent", "child"):
            if inv.get(f) not in entities:
                errs.append(f"{nm}: '{f}' must be one of {', '.join(entities)}")
        if not isinstance(inv.get("ref"), str):
            errs.append(f"{nm}: 'ref' must name the child's field that holds its parent's id")
        errs += _validate_bound(nm, "within", inv.get("within"), user)
    elif t == "clustered_arrival":
        errs += _validate_key(nm, "key", inv.get("key"), entities)
        errs += _validate_bound(nm, "within", inv.get("within"), user)
    elif t == "punctuation":
        errs += _validate_key(nm, "key", inv.get("key"), entities)
        c = inv.get("closer")
        if not isinstance(c, dict) or c.get("entity") not in entities or not isinstance(c.get("key"), str) \
                or set(c) - {"entity", "key", "where"} or not isinstance(c.get("where", {}), dict):
            errs.append(f"{nm}: 'closer' must be {{\"entity\": E, \"key\": F[, \"where\": {{field: value}}]}}")
        if "at" in inv:
            errs += _validate_bound(nm, "at", inv["at"], user)
    return errs

def _time(x):
    if not isinstance(x, str):
        return None
    try:
        return ms(x)
    except (ValueError, TypeError):
        return None

def _bound(b, rec, user):
    b = b or {}
    f = b.get("field", EVENT_TIME)
    v = _time(rec.get(f))
    if v is None:
        return None, f"field '{f}' {'missing' if f not in rec else 'not a time'}"
    return v + (int(user[b["user"]]) if b.get("user") is not None else 0), None

def members(inv):
    if inv["type"] == "referential_bound":
        return [(inv["child"], inv["ref"])]
    return list(inv["key"].items())

def _is_closer(inv, ev):
    c = inv["closer"]; x = ev.get(c["entity"])
    return x is not None and not any(x.get(f) != val for f, val in c.get("where", {}).items())

def closing_times(inv, stream, user=None, anchors=None):
    user, t, e, bad = user or {}, inv["type"], {}, []
    anc = anchors if anchors is not None else {}
    carriers = None
    if t == "clustered_arrival" and inv["within"].get("field", EVENT_TIME) != EVENT_TIME:
        F = inv["within"]["field"]
        carriers = {ent for ent in inv["key"] if any(ev.get(ent) is not None and F in ev[ent] for _, ev in stream)}
        if not carriers:
            bad.append(f"no record of the key's entities ({', '.join(inv['key'])}) carries the field '{F}'")
    for i, (p, ev) in enumerate(stream):
        if t == "referential_bound":
            x = ev.get(inv["parent"])
            if x is None:
                continue
            k = x.get(_id_field(inv["parent"]))
            if k in e:
                continue
            v, why = _bound(inv["within"], x, user)
            if v is not None:
                anc[k] = _time(x.get(EVENT_TIME))
        elif t == "clustered_arrival":
            ent, k = _member_key(inv, ev)
            if ent is None:
                continue
            a = _time(ev[ent].get(EVENT_TIME))
            if a is not None:
                anc[k] = min(a, anc.get(k, a))
            if carriers is not None and ent not in carriers:
                continue
            v, why = _bound(inv["within"], ev[ent], user)
        else:
            if not _is_closer(inv, ev):
                continue
            k = ev[inv["closer"]["entity"]].get(inv["closer"]["key"])
            if k in e:
                continue
            v, why = _bound(inv.get("at"), ev[inv["closer"]["entity"]], user)
            if v is not None:
                anc[k] = _time(ev[inv["closer"]["entity"]].get(EVENT_TIME))
        if v is None:
            bad.append(f"record {i}: {why}")
            continue
        e[k] = min(v, e.get(k, v))
    return e, bad

def _member_key(inv, ev):
    for ent, f in members(inv):
        if ev.get(ent) is not None:
            return ent, ev[ent].get(f)
    return None, None

def stretch(stream):
    top, start, best = {}, {}, 0
    for p, ev in stream:
        x = _ev(ev)
        v = _time(x.get(EVENT_TIME)) if x is not None else None
        if v is None:
            continue
        if p not in top or v > top[p] + DELTA_GUARD_MS:
            start[p] = top[p] = v
        elif v > top[p]:
            top[p] = v
        best = max(best, top[p] - start[p])
    return best

def check_closing(inv, stream, user=None):
    user = user or {}
    anchors = {}
    e, bad = closing_times(inv, stream, user, anchors)
    viol, first, n = len(bad), list(bad[:5]), 0
    ext = [e[k] - anchors[k] for k in e if anchors.get(k) is not None]
    extent = max(ext) if ext else 0
    if inv["type"] == "referential_bound" and inv["within"].get("field", EVENT_TIME) == EVENT_TIME:
        extent = max(extent, int(user[inv["within"]["user"]]))
    if ext and extent <= 0 and not (inv["type"] == "punctuation" and "at" not in inv):
        viol += 1
        first.append(f"the bound has zero extent on every key ({len(ext)} keys: its closing time is the event time of the "
                     "record it is read from): no bound beyond the watermark delay, which is what the generator's "
                     "in-flight window gives, not a deadline the data declares")
    extent = max(extent, 0)
    top, closed = {}, {}
    punct = inv["type"] == "punctuation"
    at_record = punct and "at" not in inv
    wait = inv["type"] == "referential_bound" and inv["within"].get("field", EVENT_TIME) == EVENT_TIME
    if wait:
        B, child_min, seen_parent = int(user[inv["within"]["user"]]), {}, set()
        for _, ev in stream:
            x = ev.get(inv["child"])
            if x is not None and _time(x.get(EVENT_TIME)) is not None:
                k = x.get(inv["ref"]); child_min[k] = min(child_min.get(k, 1 << 62), _time(x[EVENT_TIME]))
    for i, (p, ev) in enumerate(stream):
        x = _ev(ev)
        if x is None:
            continue
        W = top[p] - DELTA_GUARD_MS if p in top else None
        skip = False
        if punct and _is_closer(inv, ev):
            kc = ev[inv["closer"]["entity"]].get(inv["closer"]["key"])
            if kc not in closed:
                closed[kc] = p; skip = True
        ent, k = _member_key(inv, ev)
        if ent is not None and k in e and not skip:
            n += 1
            if at_record and closed.get(k) == p:
                viol += 1
                if len(first) < 5:
                    first.append(f"record {i}: {ent} of key {k} follows the key's closing record in partition {p}")
            elif W is not None and W >= e[k]:
                viol += 1
                if len(first) < 5:
                    first.append(f"record {i}: {ent} of key {k} arrives in partition {p} at its split's watermark, "
                                 f"{W - e[k]} ms at or past the key's closing time")
        if wait and ev.get(inv["parent"]) is not None:
            k2 = ev[inv["parent"]].get(_id_field(inv["parent"]))
            if k2 not in seen_parent:
                seen_parent.add(k2)
                if k2 in child_min:
                    n += 1
                    if W is not None and W >= child_min[k2] + B:
                        viol += 1
                        if len(first) < 5:
                            first.append(f"record {i}: {inv['parent']} {k2} arrives in partition {p} at its split's "
                                         f"watermark, {W - child_min[k2] - B} ms past the bound of a child waiting for it")
        v = _time(x.get(EVENT_TIME))
        if v is not None:
            top[p] = max(v, top.get(p, v))
    if n == 0:
        viol += 1
        first.append("no record of a key with a closing time on this stream (the invariant constrains nothing here)")
    return {"records": n, "violations": viol, "first": first[:5], "stretch_ms": stretch(stream), "extent_ms": extent,
            "needed_ms": STRETCH_FACTOR * (DELTA_GUARD_MS + extent)}

def _clock_updater(nparts):
    best = {}

    def upd(part, t):
        if t > best.get(part, -1 << 62):
            best[part] = t
        return min(best.values()) if len(best) >= nparts else -1 << 62
    return upd

SCHEMAS = {"nexmark": {"open": "auction", "open_id": "id", "follow": "bid", "follow_ref": "auction"},
           "trace": {"open": "pickup", "open_id": "trip", "follow": "dropoff", "follow_ref": "trip"},
           "ysb": {"open": None, "open_id": None, "follow": "ad_event", "follow_ref": None}}
ENTITIES = ("person", "auction", "bid", "pickup", "dropoff")

SCHEMA_ENTITIES = {"nexmark": ("person", "auction", "bid"), "trace": ("pickup", "dropoff"),
                   "ysb": ()}

def schema_name(stream):
    for _, e in stream[:1000]:
        if e.get("pickup") or e.get("dropoff"):
            return "trace"
        if is_ad_event(e):
            return "ysb"
    return "nexmark"

def entities_of(stream):
    return SCHEMA_ENTITIES[schema_name(stream)]

def schema_of(stream):
    return SCHEMAS[schema_name(stream)]

def is_ad_event(e):
    return "event_time" in e and "ad_id" in e

def _id_field(entity):
    return "trip" if entity in ("pickup", "dropoff") else "id"

def _ev(e):
    if is_ad_event(e):
        return e
    for k in ENTITIES:
        if e.get(k):
            return e[k]

def event_ms(e):
    ev = _ev(e)
    return int(ev["event_time"]) if "event_time" in ev else ms(ev["dateTime"])

def check(inv, stream, nparts, user=None):
    t = inv["type"]
    if t in CLOSING_TEMPLATES:
        return check_closing(inv, stream, user)
    viol, first, n = 0, [], 0
    sc = schema_of(stream)
    OPEN, OID, FOLLOW, FREF = sc["open"], sc["open_id"], sc["follow"], sc["follow_ref"]
    if t == "unique":
        seen = set()
        for i, (p, e) in enumerate(stream):
            x = e.get(inv["entity"])
            if x is None:
                continue
            n += 1
            idf = _id_field(inv["entity"])
            if x[idf] in seen:
                viol += 1
                if len(first) < 5:
                    first.append(f"record {i}: {inv['entity']} id {x[idf]} repeated")
            seen.add(x[idf])
    elif t in ("lifetime", "partner_before"):
        clock = _clock_updater(nparts)
        opened, waiting = {}, {}
        D = inv["delta_ms"]
        for i, (p, e) in enumerate(stream):
            ev = _ev(e)
            c = clock(p, ms(ev["dateTime"]))
            if e.get(OPEN):
                a = e[OPEN]
                opened[a[OID]] = ms(a[inv.get("from", "dateTime")])
                waiting.pop(a[OID], None)
            elif e.get(FOLLOW):
                b = e[FOLLOW]
                n += 1
                if t == "lifetime":
                    o = opened.get(b[FREF])
                    if o is not None and c > o + D:
                        viol += 1
                        if len(first) < 5:
                            first.append(f"record {i}: {FOLLOW} for {OPEN} {b[FREF]} at clock {c}, {c - o - D} ms past its lifetime")
                elif b[FREF] not in opened:
                    waiting.setdefault(b[FREF], ms(b["dateTime"]))
            if t == "partner_before":
                for aid, bt in list(waiting.items())[:64]:
                    if c > bt + D:
                        viol += 1
                        if len(first) < 5:
                            first.append(f"record {i}: {OPEN} {aid} still missing {c - bt - D} ms after the {FOLLOW}'s lifetime")
                        del waiting[aid]
    elif t == "monotone":
        last = {}
        for i, (p, e) in enumerate(stream):
            x = e.get(inv["entity"])
            if x is None:
                continue
            n += 1
            k = tuple(x[f] for f in inv["key"])
            v = ms(x[inv["field"]]) if "ateTime" in inv["field"] or inv["field"] == "expires" else x[inv["field"]]
            if k in last and v < last[k]:
                viol += 1
                if len(first) < 5:
                    first.append(f"record {i}: key {k}: {inv['field']} decreased by {last[k] - v}")
            last[k] = max(v, last.get(k, v))
    elif t in ("disorder", "bounded_disorder"):
        top = {}
        for i, (p, e) in enumerate(stream):
            ev = _ev(e)
            if ev is None:
                continue
            n += 1
            v = event_ms(e)
            if p in top and v <= top[p] - inv["delta_ms"]:
                viol += 1
                if len(first) < 5:
                    first.append(f"record {i}: partition {p}: {top[p] - v} ms behind the partition's largest event time")
            top[p] = max(v, top.get(p, v))
    elif t == "dense_increasing":
        ids, last, dec = {}, {}, 0
        for p, e in stream:
            x = e.get(inv["entity"])
            if x is None:
                continue
            v = x[_id_field(inv["entity"])]
            ids.setdefault(p, []).append(v)
            if p in last and v <= last[p]:
                dec += 1
            last[p] = v
        n = sum(len(v) for v in ids.values())
        fill = min((len(set(v)) / (max(v) - min(v) + 1) for v in ids.values()), default=0)
        viol = (0 if fill >= inv["min_fill"] else 1) + dec
        first = [f"lowest fill of a split {fill:.3f}", f"{dec} ids not increasing within their split"]
    elif t == "dense":
        ids = [e[inv["entity"]][_id_field(inv["entity"])] for _, e in stream if e.get(inv["entity"])]
        n = len(ids)
        fill = len(set(ids)) / (max(ids) - min(ids) + 1) if ids else 0
        viol = 0 if fill >= inv["min_fill"] else 1
        first = [f"fill {fill:.3f}"]
    else:
        raise ValueError(f"unknown invariant type {t}")
    return {"records": n, "violations": viol, "first": first}

def profile(invs, streams, alpha=0.05, user=None):
    m = max(len(invs), 1)
    out = []
    for inv in invs:
        r = {"invariant": inv, "streams": {}}
        uc = sorted({b["user"] for b in (inv.get("within"), inv.get("at")) if isinstance(b, dict) and b.get("user")}) \
            if inv.get("type") in CLOSING_TEMPLATES else []
        if uc:
            r["user_constants"] = {u: (user or {})[u] for u in uc}
        for name, (s, nparts) in streams.items():
            c = check(inv, s, nparts, user)
            if c["violations"] == 0 and c["records"]:
                c["p_bound"] = math.log(m / alpha) / c["records"]
            r["streams"][name] = c
        r["holds"] = all(c["violations"] == 0 for c in r["streams"].values())
        if inv.get("type") in CLOSING_TEMPLATES and r["holds"] and r["streams"] and \
                not any(c["stretch_ms"] >= c["needed_ms"] for c in r["streams"].values()):
            r["holds"] = False
            r["why"] = ("not checkable on these samples: no sample holds a contiguous stretch of event time of at least "
                        f"{STRETCH_FACTOR} x (watermark delay {DELTA_GUARD_MS} ms + the bound's largest extent) ("
                        + "; ".join(f"{nm}: longest stretch {c['stretch_ms']} ms, needed {c['needed_ms']} ms"
                                    for nm, c in r["streams"].items())
                        + "), so a record arriving after its key's closing time could not have been seen")
        out.append(r)
    return out
