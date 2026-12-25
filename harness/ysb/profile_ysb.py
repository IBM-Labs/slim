#!/usr/bin/env python3
"""usage: profile_ysb.py [--topic ysb-dev-p24] [--limit 5000000] [--bootstrap localhost:9092] [--file F] [--campaigns CSV]"""
import argparse, collections, json, os, subprocess
from pathlib import Path

def records(topic, bootstrap, limit, kafka_home):
    cmd = [str(Path(kafka_home) / "bin/kafka-console-consumer.sh"), "--bootstrap-server", bootstrap,
           "--topic", topic, "--from-beginning", "--timeout-ms", "20000", "--max-messages", str(limit),
           "--property", "print.partition=true"]
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, bufsize=1 << 20)
    for line in p.stdout:
        part, _, j = line.partition("\t")
        try:
            yield int(part.split(":")[-1]), json.loads(j)
        except ValueError:
            continue
    p.wait()

def pct(a, b):
    return f"{a:,} ({100 * a / max(b, 1):.2f}%)"

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="ysb-dev-p24")
    ap.add_argument("--limit", type=int, default=5_000_000)
    ap.add_argument("--bootstrap", default=os.environ.get("BS_KAFKA", "localhost:9092"))
    ap.add_argument("--kafka-home", default=os.environ.get("BS_KAFKA_HOME", "/opt/kafka_2.13-4.4.0"))
    ap.add_argument("--file", help="read a partition<TAB>json file instead of the topic")
    ap.add_argument("--campaigns", help="the campaigns table of the stream read (CSV ad_id,campaign_id)")
    a = ap.parse_args()
    src = records(a.topic, a.bootstrap, a.limit, a.kafka_home)
    if a.file:
        src = ((int(l.split("\t", 1)[0]), json.loads(l.split("\t", 1)[1])) for l in open(a.file))
    camp = {}
    if a.campaigns and Path(a.campaigns).exists():
        camp = dict(l.rstrip("\n").split(",") for l in list(open(a.campaigns))[1:] if l.strip())
    et, at, ips = collections.Counter(), collections.Counter(), collections.Counter()
    ids = {k: collections.Counter() for k in ("user_id", "page_id", "ad_id")}
    views_c = collections.Counter(); missing = 0
    n = 0; first = None; last_t = -1; back = maxback = 0; top = {}; pback = pmax = 0; per_ms = collections.Counter(); txt = 0
    for p, e in src:
        n += 1; et[e["event_type"]] += 1; at[e["ad_type"]] += 1; ips[e["ip_address"]] += 1
        for k in ids:
            ids[k][e[k]] += 1
        if isinstance(e["event_time"], str):
            txt += 1
        t = int(e["event_time"]); first = t if first is None else first; per_ms[t] += 1
        if t < last_t:
            back += 1; maxback = max(maxback, last_t - t)
        last_t = max(last_t, t)
        if p in top and t < top[p]:
            pback += 1; pmax = max(pmax, top[p] - t)
        top[p] = max(t, top.get(p, t))
        if camp:
            c = camp.get(e["ad_id"])
            if c is None:
                missing += 1
            elif e["event_type"] == "view":
                views_c[c] += 1
    span = (last_t - first) / 1000 if n else 0
    print(f"== {a.file or a.topic}: {n:,} events in {len(top)} partitions; event-time span {span:,.1f} s")
    print("\n== Event and ad types")
    print("  event_type: " + ", ".join(f"{k} {pct(v, n)}" for k, v in et.most_common()))
    print("  ad_type: " + ", ".join(f"{k} {pct(v, n)}" for k, v in at.most_common()))
    print("\n== Uniqueness")
    for k, c in ids.items():
        v = sorted(c.values())
        print(f"  {k}: {len(c):,} distinct; repeats per value min {v[0]:,}, median {v[len(v) // 2]:,}, max {v[-1]:,}"
              f" (values seen once: {sum(1 for x in v if x == 1):,})")
    if camp:
        per = collections.Counter(camp.values())
        print(f"\n== Campaigns table ({a.campaigns})")
        print(f"  {len(camp):,} ads in {len(per):,} campaigns; ads per campaign min {min(per.values())}, max {max(per.values())}")
        print(f"  events whose ad is not in the table: {pct(missing, n)}; ads of the topic in the table: "
              f"{sum(1 for x in ids['ad_id'] if x in camp):,} of {len(ids['ad_id']):,}")
    print("\n== Skew (share of records held by the most frequent keys)")
    sk = [(k, c) for k, c in ids.items()] + ([("views per campaign", views_c)] if camp else [])
    for nm, c in sk:
        v = [x for _, x in c.most_common()]; s = sum(v) or 1
        print(f"  {nm:18s} top1 {100 * sum(v[:1]) / s:.2f}%, top10 {100 * sum(v[:10]) / s:.2f}%, top100 {100 * sum(v[:100]) / s:.2f}%; distinct {len(v):,}")
    print("\n== Event time and order")
    print(f"  events per second of event time: {n / max(span, 1e-3):,.0f}; events per millisecond min {min(per_ms.values())}, "
          f"max {max(per_ms.values())}")
    print(f"  records behind an earlier record of their partition: {pct(pback, n)}; max {pmax:,} ms")
    print(f"  records dated before an earlier record of the topic (in the order read): {pct(back, n)}; max {maxback:,} ms")
    print("\n== Value ranges")
    print(f"  ip_address: {len(ips)} distinct: {', '.join(f'{k} ({v:,})' for k, v in ips.most_common(5))}")
    print(f"  event_time written as a JSON string in {pct(txt, n)} of the records; first {first}, last {last_t}")

if __name__ == "__main__":
    main()
