"""usage: python3 -m lib.daystream GATE.jsonl OUT.jsonl     (from harness/structured; prints the shift and the midnight)"""
import json, sys
from .events import ms, ts
from .violations import day_shift, shift_event

def _time(e):
    for k in ("person", "auction", "bid"):
        if e.get(k):
            return e[k]["dateTime"]

def main():
    src, out = sys.argv[1], sys.argv[2]
    lo = hi = None
    for l in open(src):
        t = ms(_time(json.loads(l.split("\t", 1)[1])))
        lo = t if lo is None or t < lo else lo
        hi = t if hi is None or t > hi else hi
    d, m = day_shift([(0, {"person": {"dateTime": ts(lo)}}), (0, {"person": {"dateTime": ts(hi)}})])
    if m is None or d == 0 and not (lo < m <= hi):
        sys.exit(f"no midnight within the stream ({ts(lo)} .. {ts(hi)})")
    n = 0
    with open(out + ".tmp", "w") as o:
        for l in open(src):
            p, j = l.split("\t", 1)
            o.write(f"{p}\t{json.dumps(shift_event(json.loads(j), d), separators=(',', ':'))}\n"); n += 1
    import os; os.replace(out + ".tmp", out)
    print(json.dumps({"records": n, "shift_ms": d, "midnight": ts(m), "first": ts(lo + d), "last": ts(hi + d),
                      "midnight_at": round((m - lo - d) / (hi - lo), 3)}))

if __name__ == "__main__":
    main()
