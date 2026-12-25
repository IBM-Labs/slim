import json
import math

STATEFUL = ["q23", "q9", "q7", "q20", "q16", "q4", "q19", "q18", "q11", "q5",
            "q15", "q17", "q8", "q12", "q3"]
FLOOR = 1e6

def gmean(v):
    return math.exp(sum(map(math.log, v)) / len(v))

def ranks(v):
    order = sorted(range(len(v)), key=lambda i: v[i])
    r = [0] * len(v)
    for k, i in enumerate(order):
        r[i] = k
    return r

def spearman(a, b):
    ra, rb, n = ranks(a), ranks(b), len(a)
    return 1 - 6 * sum((x - y) ** 2 for x, y in zip(ra, rb)) / (n * (n * n - 1))

rows = {r["q"]: r for r in json.load(open("data/main.json"))}
for mode in ("forst", "live"):
    gains, ratios = [], []
    for q in STATEFUL:
        r = rows[q]
        stock = r["stock"]["state"]
        heap = (r.get("tuned") or {}).get("heap") or {}
        if mode == "live" and r["plan"] == "W" and heap.get("state"):
            stock = heap["state"]
        gains.append(gmean([r["stock"]["cpu"] / r[a]["cpu"] for a in ("slim1", "slim2")]))
        ratios.append(stock / gmean([max(r[a]["state"], FLOOR) for a in ("slim1", "slim2")]))
    lean = [g for g, x in zip(gains, ratios) if x > 10]
    rest = [g for g, x in zip(gains, ratios) if x <= 10]
    print(f"{mode:5s}: keep <1/10 of stock: {len(lean)} queries, {gmean(lean):.0f}x; "
          f"others: {len(rest)} queries, {gmean(rest):.0f}x; Spearman {spearman(gains, ratios):.2f}")
