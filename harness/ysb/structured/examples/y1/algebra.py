from lib.algebra import Keyed, Map
from lib.events import ts
from lib.ysb import campaigns

W = 10_000
CAMPAIGN = campaigns()

def views(e):
    if e.get("event_type") != "view":
        return []
    c = CAMPAIGN.get(e["ad_id"])
    if c is None:
        return []
    t = int(e["event_time"])
    return [{"campaign_id": c, "ws": t // W * W, "_p": e.get("_p", 0)}]

def count(h):
    return [{"campaign_id": h[0]["campaign_id"], "window_end": ts(h[0]["ws"] + W), "cnt": len(h)}]

OPS = [Map(views, "views"),
       Keyed("count", lambda r: (r["campaign_id"], r["ws"]), count, kind="window", mode="append")]
