from lib.algebra import Keyed

def key(e):
    if e.get("auction"):
        return e["auction"]["id"]
    if e.get("bid"):
        return e["bid"]["auction"]
    return None

COLS = ("auction", "bidder", "price", "channel", "url")

def result(h):
    auctions = [e["auction"] for e in h if e.get("auction")]
    bids = [e["bid"] for e in h if e.get("bid")]
    out = []
    for a in auctions:
        if a["category"] != 10:
            continue
        for b in bids:
            out.append({**{c: b[c] for c in COLS}, "bid_dateTime": b["dateTime"], "bid_extra": b["extra"],
                        "itemName": a["itemName"], "description": a["description"], "initialBid": a["initialBid"],
                        "reserve": a["reserve"], "auction_dateTime": a["dateTime"], "expires": a["expires"],
                        "seller": a["seller"], "category": a["category"], "auction_extra": a["extra"]})
    return out

OPS = [Keyed("join", key, result, kind="join", mode="append")]
