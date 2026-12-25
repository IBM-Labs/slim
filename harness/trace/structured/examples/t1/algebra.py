from lib.algebra import Keyed

def trip(e):
    x = e.get("pickup") or e.get("dropoff")
    return x["trip"] if x else None

def join(h):
    ps = [e["pickup"] for e in h if e.get("pickup")]
    ds = [e["dropoff"] for e in h if e.get("dropoff")]
    return [{"pu_zone": p["pu_zone"], "fare": d["fare"]} for p in ps for d in ds]

def agg(h):
    return [{"pu_zone": h[0]["pu_zone"], "trips": len(h), "fare": sum(r["fare"] for r in h)}]

OPS = [Keyed("join", trip, join, kind="join", mode="append"),
       Keyed("agg", lambda r: r["pu_zone"], agg, kind="aggregate", mode="upsert")]
