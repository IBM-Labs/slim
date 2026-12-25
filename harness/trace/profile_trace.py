#!/usr/bin/env python3
"""usage: profile_trace.py [--topic trace-dev-p24] [--limit 5000000] [--bootstrap localhost:9092]"""
import argparse, collections, datetime, json, os, subprocess
from pathlib import Path

def records(topic, bootstrap, limit, kafka_home):
    cmd = [str(Path(kafka_home) / "bin/kafka-console-consumer.sh"), "--bootstrap-server", bootstrap,
           "--topic", topic, "--from-beginning", "--timeout-ms", "20000", "--max-messages", str(limit)]
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, bufsize=1 << 20)
    for line in p.stdout:
        try:
            yield json.loads(line)
        except ValueError:
            continue
    p.wait()

EPOCH = datetime.datetime(1970, 1, 1)

def ms(ts):
    whole, _, frac = ts.partition(".")
    d = datetime.datetime.strptime(whole, "%Y-%m-%d %H:%M:%S")
    return int((d - EPOCH).total_seconds()) * 1000 + int((frac + "000")[:3])

def pct(a, b):
    return f"{a:,} ({100 * a / max(b, 1):.2f}%)"

def q(xs, ps):
    xs = sorted(xs)
    return [xs[min(len(xs) - 1, int(p * len(xs)))] for p in ps] if xs else []

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="trace-dev-p24")
    ap.add_argument("--limit", type=int, default=5_000_000)
    ap.add_argument("--bootstrap", default=os.environ.get("BS_KAFKA", "localhost:9092"))
    ap.add_argument("--kafka-home", default=os.environ.get("BS_KAFKA_HOME", "/opt/kafka_2.13-4.4.0"))
    ap.add_argument("--file", help="read a JSONL file (optionally partition<TAB>json) instead of the topic")
    a = ap.parse_args()
    src = records(a.topic, a.bootstrap, a.limit, a.kafka_home)
    if a.file:
        src = (json.loads(l.split("\t", 1)[-1]) for l in open(a.file))
    n = collections.Counter(); pick, drop = {}, {}
    dup_p = dup_d = before = 0; lag = []; puz, doz = collections.Counter(), collections.Counter()
    fares, totals, dist, pas = [], [], [], collections.Counter(); last = -1; back = 0; maxback = 0; first = None
    for e in src:
        x = e.get("pickup") or e.get("dropoff"); t = ms(x["dateTime"]); first = t if first is None else first
        if t < last:
            back += 1; maxback = max(maxback, last - t)
        last = max(last, t)
        if e.get("pickup"):
            n["pickup"] += 1; tr = x["trip"]
            if tr in pick: dup_p += 1
            pick[tr] = t; puz[x["pu_zone"]] += 1; pas[x["passengers"]] += 1
            if tr in drop: before += 1; lag.append(drop[tr] - t)
        else:
            n["dropoff"] += 1; tr = x["trip"]
            if tr in drop: dup_d += 1
            drop[tr] = t; doz[x["do_zone"]] += 1; fares.append(x["fare"]); totals.append(x["total"]); dist.append(x["distance"])
            if tr in pick: lag.append(t - pick[tr])
    tot = n["pickup"] + n["dropoff"]
    print(f"== {a.file or a.topic}: {tot:,} events (pickups {n['pickup']:,}, dropoffs {n['dropoff']:,}); event-time span "
          f"{(last - first) / 3.6e6:.1f} h")
    print("\n== Uniqueness and pairing of trips")
    print(f"  pickup.trip repeated {dup_p}; dropoff.trip repeated {dup_d}")
    print(f"  pickups without a dropoff in the topic: {pct(len(set(pick) - set(drop)), len(pick))}; dropoffs without a pickup: "
          f"{pct(len(set(drop) - set(pick)), len(drop))}")
    print(f"  dropoffs that arrive before their pickup: {pct(before, len(drop))}")
    print("\n== Pickup -> dropoff (event time)")
    qs = q(lag, [0, 0.5, 0.9, 0.99, 0.999, 0.9999, 1])
    print("  ms quantiles p0 p50 p90 p99 p99.9 p99.99 max: " + ", ".join(f"{v:,}" for v in qs))
    for lim, nm in ((0, "negative"), (3600_000, "over 1 h"), (3 * 3600_000, "over 3 h"), (86400_000, "over 1 day")):
        k = sum(1 for v in lag if (v < 0 if lim == 0 else v > lim)); print(f"  {nm}: {pct(k, len(lag))}")
    print("\n== Skew (share of records held by the most frequent keys)")
    for nm, c in (("pickup.pu_zone", puz), ("dropoff.do_zone", doz)):
        v = [x for _, x in c.most_common()]; s = sum(v)
        print(f"  {nm:16s} top1 {100 * sum(v[:1]) / s:.1f}%, top10 {100 * sum(v[:10]) / s:.1f}%, top100 {100 * sum(v[:100]) / s:.1f}%; distinct {len(v)}")
    print("\n== Order of records")
    print(f"  records dated before an earlier record of the topic: {pct(back, tot)}; max {maxback:,} ms")
    print("\n== Value ranges")
    for nm, xs in (("fare (cents)", fares), ("total (cents)", totals), ("distance (1/100 mi)", dist)):
        v = q(xs, [0, 0.5, 0.99, 1]); print(f"  {nm}: min {v[0]:,}, p50 {v[1]:,}, p99 {v[2]:,}, max {v[3]:,}")
    print(f"  passengers: {sorted(pas.items())[:12]}")

if __name__ == "__main__":
    main()
