#!/usr/bin/env python3
"""usage: profile_data.py [--topic nexmark-dev] [--limit 5000000] [--bootstrap localhost:9092]"""
import argparse, collections, datetime, json, os, statistics, subprocess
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

def q(xs, *ps):
    xs = sorted(xs)
    return [xs[min(int(p * len(xs)), len(xs) - 1)] for p in ps] if xs else [0] * len(ps)

def top_share(counter, ks=(1, 10, 100)):
    total = sum(counter.values()) or 1
    common = [c for _, c in counter.most_common(max(ks))]
    return ", ".join(f"top{k} {100 * sum(common[:k]) / total:.1f}%" for k in ks)

def dense(ids):
    if not ids:
        return "none"
    lo, hi = min(ids), max(ids)
    return f"{len(ids):,} distinct in [{lo:,}, {hi:,}], {100 * len(ids) / (hi - lo + 1):.1f}% of the range filled"

def pct(a, b):
    return f"{a:,} ({100 * a / max(b, 1):.2f}%)"

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default="nexmark-dev")
    ap.add_argument("--limit", type=int, default=5_000_000)
    ap.add_argument("--bootstrap", default=os.environ.get("BS_KAFKA", "localhost:9092"))
    ap.add_argument("--kafka-home", default=os.environ.get("BS_KAFKA_HOME", "/opt/kafka_2.13-4.4.0"))
    a = ap.parse_args()

    n = collections.Counter()
    person_count, person_time = collections.Counter(), {}
    auction_count, auction = collections.Counter(), {}
    auctions_per_seller = collections.Counter()
    bids = []
    channel = collections.Counter()
    prices = []
    for e in records(a.topic, a.bootstrap, a.limit, a.kafka_home):
        t = e.get("event_type")
        n[t] += 1
        if t == 0:
            p = e["person"]
            person_count[p["id"]] += 1
            person_time[p["id"]] = ms(p["dateTime"])
        elif t == 1:
            au = e["auction"]
            auction_count[au["id"]] += 1
            auction[au["id"]] = (ms(au["dateTime"]), ms(au["expires"]), au["category"])
            auctions_per_seller[au["seller"]] += 1
        elif t == 2:
            b = e["bid"]
            bids.append((b["auction"], b["bidder"], ms(b["dateTime"])))
            channel[b["channel"]] += 1
            prices.append(b["price"])

    nb = len(bids)
    print(f"== {a.topic}: {sum(n.values()):,} events (persons {n[0]:,}, auctions {n[1]:,}, bids {n[2]:,})\n")

    print("== Uniqueness and density of ids")
    print(f"  person.id:  repeated {sum(1 for c in person_count.values() if c > 1):,}; {dense(person_count.keys())}")
    print(f"  auction.id: repeated {sum(1 for c in auction_count.values() if c > 1):,}; {dense(auction_count.keys())}")
    print("  (the topic interleaves parallel generator splits, each with its own id range; a prefix of the\n"
          "   topic covers only the start of each range, so fill is low unless the whole topic is read)")

    print("\n== Join fan-out")
    bids_per_auction = collections.Counter(x for x, _, _ in bids)
    matched = [c for k, c in bids_per_auction.items() if k in auction]
    print(f"  auctions with bids {len(matched):,}; bids per auction p50 {q(matched, .5)[0]}, "
          f"p99 {q(matched, .99)[0]}, max {max(matched, default=0):,}")
    print(f"  auctions per bid (bid.auction = auction.id): at most "
          f"{max((auction_count[k] for k in bids_per_auction if k in auction_count), default=0)}")
    print(f"  bids whose auction never appears: {pct(sum(c for k, c in bids_per_auction.items() if k not in auction), nb)}")
    print(f"  bids whose bidder never appears as a person: {pct(sum(1 for _, b, _ in bids if b not in person_time), nb)}")
    print(f"  auctions per seller: p50 {q(auctions_per_seller.values(), .5)[0]}, max {max(auctions_per_seller.values(), default=0):,}")

    print("\n== Skew (share of records held by the most frequent keys)")
    print(f"  bid.auction    {top_share(bids_per_auction)}")
    print(f"  bid.bidder     {top_share(collections.Counter(b for _, b, _ in bids))}")
    print(f"  auction.seller {top_share(auctions_per_seller)}")
    print(f"  bid.channel    {top_share(channel)}; distinct {len(channel):,}")

    print("\n== Event-time relations (dateTime fields)")
    all_t = [v[0] for v in auction.values()] + [t for _, _, t in bids]
    print(f"  event-time span of the topic: {(max(all_t) - min(all_t)) / 1000:.1f} s")
    win = [hi - lo for lo, hi, _ in auction.values()]
    p50, p99 = q(win, .5, .99)
    print(f"  auction window (expires - dateTime) ms: p50 {p50}, p99 {p99}, max {max(win, default=0)}")
    with_a = [(auction[x], t) for x, _, t in bids if x in auction]
    early = [w[0] - t for w, t in with_a if t < w[0]]
    late = [t - w[1] for w, t in with_a if t > w[1]]
    print(f"  bids dated before their auction opens: {pct(len(early), nb)}; lead ms p50 {q(early, .5)[0]}, "
          f"p99 {q(early, .99)[0]}, max {max(early, default=0)}")
    print(f"  bids dated after their auction expires: {pct(len(late), nb)}; lag ms p50 {q(late, .5)[0]}, "
          f"p99 {q(late, .99)[0]}, max {max(late, default=0)}; over 1 s: {sum(1 for x in late if x > 1000):,}")
    last_bid = {}
    for x, _, t in bids:
        last_bid[x] = max(last_bid.get(x, t), t)
    life = [last_bid[k] - auction[k][0] for k in last_bid if k in auction]
    print(f"  auction open -> its last bid, ms: p50 {q(life, .5)[0]}, p99 {q(life, .99)[0]}, max {max(life, default=0)}")
    bb = [person_time[b] - t for _, b, t in bids if b in person_time and t < person_time[b]]
    print(f"  bids dated before their bidder's person event: {pct(len(bb), nb)}; lead ms p50 {q(bb, .5)[0]}, "
          f"max {max(bb, default=0)}")

    print("\n== Value ranges")
    if prices:
        p50, p99 = q(prices, .5, .99)
        print(f"  bid.price: min {min(prices):,}, p50 {p50:,}, p99 {p99:,}, max {max(prices):,}")
    print(f"  auction.category: {sorted(collections.Counter(c for _, _, c in auction.values()).items())}")
    print("\nThese facts hold for this sample. Before relying on one, decide what the job does if it stops "
          "holding (see CONTEXT.md, 'Opportunities').")

if __name__ == "__main__":
    main()
