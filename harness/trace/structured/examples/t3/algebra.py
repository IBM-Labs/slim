from lib.algebra import Keyed

def trip(e):
    x = e.get("pickup") or e.get("dropoff")
    return x["trip"] if x else None

def join(h):
    ps = [e["pickup"] for e in h if e.get("pickup")]
    ds = [e["dropoff"] for e in h if e.get("dropoff")]
    return [{"pu_zone": p["pu_zone"], "day": p["dateTime"][:10], "do_zone": d["do_zone"]} for p in ps for d in ds]

def distinct(h):
    return [{"pu_zone": h[0]["pu_zone"], "day": h[0]["day"], "do_zones": len({r["do_zone"] for r in h})}]

OPS = [Keyed("join", trip, join, kind="join", mode="append"),
       Keyed("distinct", lambda r: (r["pu_zone"], r["day"]), distinct, kind="aggregate", mode="upsert")]
