from lib.events import ts

W = 10_000
INVARIANTS = []

def KEY(r):
    return (r["campaign_id"], r["ws"])

def lift(r):
    return (r["campaign_id"], r["ws"], 1)

def identity():
    return None

def merge(a, b):
    if a is None:
        return b
    if b is None:
        return a
    return (a[0], a[1], a[2] + b[2])

def output(s):
    return [] if s is None else [{"campaign_id": s[0], "window_end": ts(s[1] + W), "cnt": s[2]}]

def dominated_mutations(h):
    return [("reversed", list(reversed(h)))]
