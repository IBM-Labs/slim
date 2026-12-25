from lib.algebra import Keyed, Map
from lib.events import ms, ts

H = 3_600_000

def pickups(e):
    p = e.get("pickup")
    if not p:
        return []
    w = ms(p["dateTime"]) // H * H
    return [{"ws": w, "pu_zone": p["pu_zone"]}]

def count(h):
    return [{"ws": h[0]["ws"], "pu_zone": h[0]["pu_zone"], "num": len(h)}]

def top10(h):
    best = sorted(h, key=lambda r: (-r["num"], r["pu_zone"]))[:10]
    return [{"window_start": ts(r["ws"]), "window_end": ts(r["ws"] + H), "pu_zone": r["pu_zone"], "num": r["num"]} for r in best]

OPS = [Map(pickups, "pickups"),
       Keyed("count", lambda r: (r["ws"], r["pu_zone"]), count, kind="window", mode="upsert"),
       Keyed("top10", lambda r: r["ws"], top10, kind="topk", mode="append")]
