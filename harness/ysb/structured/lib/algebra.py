from collections import OrderedDict

class Map:
    stateful = False

    def __init__(self, fn, name="map"):
        self.fn, self.name = fn, name

class Keyed:
    stateful = True

    def __init__(self, name, key, result, kind="other", mode="upsert"):
        assert mode in ("upsert", "append")
        self.name, self.key, self.result, self.kind, self.mode = name, key, result, kind, mode

def apply(op, records):
    if not op.stateful:
        out = []
        for r in records:
            out.extend(op.fn(r))
        return out
    hist = OrderedDict()
    for r in records:
        k = op.key(r)
        if k is not None:
            hist.setdefault(k, []).append(r)
    out = []
    for k, h in hist.items():
        out.extend(op.result(h))
    return out

def run(ops, events, upto=None):
    recs = list(events)
    for op in ops[:upto]:
        recs = apply(op, recs)
    return recs

def histories(ops, events, name):
    i = [o.name for o in ops].index(name)
    recs = run(ops, events, upto=i)
    op = ops[i]
    hist = OrderedDict()
    for r in recs:
        k = op.key(r)
        if k is not None:
            hist.setdefault(k, []).append(r)
    return op, hist
