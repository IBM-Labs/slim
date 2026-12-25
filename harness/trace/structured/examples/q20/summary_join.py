from examples.q20.algebra import key as KEY, result as _ref

INVARIANTS = ["unique auction ids"]

def identity():
    return (None, None, ())

def lift(e):
    if e.get("auction"):
        a = e["auction"]
        return (a if a["category"] == 10 else None, "cat10" if a["category"] == 10 else "other", ())
    return (None, None, (e["bid"],))

def merge(s, t):
    a = s[0] or t[0]; cls = s[1] or t[1]
    return (a, cls, s[2] + t[2])

def output(s):
    a, cls, bids = s
    if cls != "cat10":
        return []
    return _ref([{"auction": a}] + [{"bid": b} for b in bids])

def dominated_mutations(h):
    bids = [e for e in h if e.get("bid")]
    if not bids or not any(e.get("auction") for e in h):
        return []
    rest = [e for e in h if not e.get("bid")]
    return [("all bids after the auction", rest + bids)]
