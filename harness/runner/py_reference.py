#!/usr/bin/env python3
"""usage: py_reference.py QUERY TOPIC OUT.json"""
import datetime, hashlib, json, subprocess, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
import run

E = datetime.datetime(1970, 1, 1)

def ms(t):
    w, _, f = t.partition(".")
    return int((datetime.datetime.strptime(w, "%Y-%m-%d %H:%M:%S") - E).total_seconds()) * 1000 + int((f + "000")[:3])

def ts(m):
    d = E + datetime.timedelta(milliseconds=m)
    s = d.strftime("%Y-%m-%d %H:%M:%S")
    f = f"{m % 1000:03d}".rstrip("0")
    return s + ("." + f if f else "")

def canon(v):
    return json.dumps(v, sort_keys=True, separators=(",", ":"))

def events(topic):
    p = subprocess.Popen([str(run.KAFKA / "bin/kafka-console-consumer.sh"), "--bootstrap-server", run.BOOTSTRAP,
                          "--topic", topic, "--from-beginning", "--timeout-ms", "20000"],
                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, bufsize=1 << 20)
    for line in p.stdout:
        yield json.loads(line)

def q11(topic):
    gap = 10_000
    by = {}
    for e in events(topic):
        if e["event_type"] == 2:
            b = e["bid"]
            by.setdefault(b["bidder"], []).append(ms(b["dateTime"]))
    rows = []
    for bidder, times in by.items():
        times.sort()
        start = last = times[0]
        n = 1
        for t in times[1:]:
            if t < last + gap:
                n += 1
            else:
                rows.append({"bidder": bidder, "bid_count": n, "starttime": ts(start), "endtime": ts(last + gap)})
                start, n = t, 1
            last = t
        rows.append({"bidder": bidder, "bid_count": n, "starttime": ts(start), "endtime": ts(last + gap)})
    return rows

BID_FIELDS = ("auction", "bidder", "price", "channel", "url", "dateTime", "extra")

def bids(topic):
    for e in events(topic):
        if e["event_type"] == 2:
            yield {k: e["bid"][k] for k in BID_FIELDS}

def q18(topic):
    best = {}
    for b in bids(topic):
        k = (b["bidder"], b["auction"])
        t = ms(b["dateTime"])
        cur = best.get(k)
        if cur is None or t > cur[0]:
            best[k] = (t, [canon(b)])
        elif t == cur[0]:
            cur[1].append(canon(b))
    return {canon([k[0], k[1]]): sorted(set(v[1])) for k, v in best.items()}

def q19(topic):
    by = {}
    for b in bids(topic):
        by.setdefault(b["auction"], []).append(b)
    rows = {}
    for a, bs in by.items():
        bs.sort(key=lambda b: -b["price"])
        for r, b in enumerate(bs[:10], start=1):
            p = b["price"]
            rows[canon([a, r])] = sorted({canon({**x, "rank_number": r}) for x in bs if x["price"] == p})
    return rows

def main():
    q, topic, out = sys.argv[1], sys.argv[2], Path(sys.argv[3])
    if q in ("q18", "q19"):
        rows = {"q18": q18, "q19": q19}[q](topic)
        keys = {"q18": ["bidder", "auction"], "q19": ["auction", "rank_number"]}[q]
        ref = {"query": q, "topic": topic, "source": "python", "keys": keys, "ties": True, "rows": rows}
        if q == "q19":
            ref["distinct_within"] = "auction"
        out.write_text(json.dumps(ref))
        print(f"{q}: {len(rows)} keys -> {out}")
        return
    rows = {"q11": q11}[q](topic)
    h = [0, 0]
    for r in rows:
        d = hashlib.sha256(canon(r).encode()).digest()
        h[0] = (h[0] + int.from_bytes(d[:8], "big")) % 2**64
        h[1] = (h[1] + int.from_bytes(d[8:16], "big")) % 2**64
    out.write_text(json.dumps({"query": q, "topic": topic, "source": "python", "rows": len(rows),
                               "hash": f"{h[0]:016x}{h[1]:016x}"}, indent=1))
    print(f"{q}: {len(rows)} rows -> {out}")

if __name__ == "__main__":
    main()
