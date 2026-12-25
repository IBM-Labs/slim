"""usage: python3 -m lib.lateness STREAM.jsonl OUT.jsonl [DELAY_MS] [WINDOW_MS]  -> prints {"late": n, "ambiguous": n}"""
import json, sys
from .events import ms
from . import invariants

def split_late(stream, delay=4000, window=10000):
    top, late, amb = {}, [], []
    for i, (p, e) in enumerate(stream):
        ev = invariants._ev(e)
        if ev is None:
            continue
        v = invariants.event_ms(e)
        if p in top:
            w = top[p] - delay
            if v <= w:
                late.append(i)
                if v > w - window:
                    amb.append(i)
        top[p] = max(v, top.get(p, v))
    return late, amb

if __name__ == "__main__":
    src, dst = sys.argv[1], sys.argv[2]
    delay = int(sys.argv[3]) if len(sys.argv) > 3 else 4000; window = int(sys.argv[4]) if len(sys.argv) > 4 else 10000
    s = []
    for l in open(src):
        p, j = l.split("\t", 1); s.append((int(p), json.loads(j)))
    late, amb = split_late(s, delay, window)
    drop = set(late)
    with open(dst, "w") as o:
        for i, (p, e) in enumerate(s):
            if i not in drop:
                o.write(f"{p}\t{json.dumps(e, separators=(',', ':'))}\n")
    print(json.dumps({"late": len(late), "ambiguous": len(amb)}))
