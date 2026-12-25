import hashlib, json

def _mix(rows):
    h0 = h1 = 0
    for r in rows:
        d = hashlib.sha256(r.encode()).digest()
        h0 = (h0 + int.from_bytes(d[:8], "big")) % 2**64
        h1 = (h1 + int.from_bytes(d[8:16], "big")) % 2**64
    return format(h0, "x") + format(h1, "x")

def canon(v):
    return json.dumps(v, sort_keys=True, separators=(",", ":"))

def compare(q, rows, ref, ref_rows=None):
    errs = []
    if q == "q4":
        got = {str(r["category"]): r["final"] for r in rows}
        if got != {k: v for k, v in ref["rows"].items()}:
            errs.append(f"q4: {got} vs {ref['rows']}")
    elif q == "q9":
        got = {str(r["id"]): r for r in rows}
        if set(got) != set(ref["rows"]):
            errs.append(f"q9: {len(got)} auctions vs {len(ref['rows'])}")
        bad = [k for k, v in ref["rows"].items() if k in got and not (
            got[k]["price"] == v["price"] and got[k]["bid_dateTime"] == v["bid_dateTime"]
            and f"{got[k]['bidder']}|{got[k]['bid_extra']}" in v["ties"])]
        if bad:
            errs.append(f"q9: {len(bad)} auctions differ, e.g. {bad[:3]}")
    elif q == "q18":
        got = {canon([r["bidder"], r["auction"]]): canon(r) for r in rows}
        if set(got) != set(ref["rows"]):
            errs.append(f"q18: {len(got)} keys vs {len(ref['rows'])}")
        bad = [k for k, ok in ref["rows"].items() if k in got and got[k] not in ok]
        if bad:
            errs.append(f"q18: {len(bad)} keys differ, e.g. {bad[:3]}")
    elif q == "q20":
        cols = ["auction", "bidder", "price", "channel", "url", "bid_dateTime", "bid_extra", "itemName", "description",
                "initialBid", "reserve", "auction_dateTime", "expires", "seller", "category", "auction_extra"]
        s = ["\u0001".join("null" if r[c] is None else str(r[c]) for c in cols) for r in rows]
        if len(s) != ref["rows"] or _mix(s) != ref["hash"]:
            errs.append(f"q20: {len(s)} rows (hash {_mix(s)}) vs {ref['rows']} (hash {ref['hash']})")
    elif q == "q23" and ref.get("source") is None:
        cols = ["bidder", "price", "channel", "url", "bid_extra", "person_id", "name", "emailAddress", "creditCard",
                "city", "state", "person_extra", "itemName", "description", "initialBid", "reserve",
                "auction_dateTime", "expires", "seller", "category", "auction_extra"]
        s = ["\u0001".join("null" if r[c] is None else str(r[c]) for c in cols) for r in rows]
        if len(s) != ref["rows"] or _mix(s) != ref["hash"]:
            errs.append(f"q23: {len(s)} rows (hash {_mix(s)}) vs {ref['rows']} (hash {ref['hash']})")
    elif q in ("q16", "q17") and ref.get("source") is None:
        k0 = "channel" if q == "q16" else "auction"
        got = {f"{r[k0]}\u0001{r['day']}": r for r in rows}
        if set(got) != set(ref["rows"]):
            errs.append(f"{q}: {len(got)} groups vs {len(ref['rows'])} in the exact answer")
        q17c = ["total_bids", "rank1_bids", "rank2_bids", "rank3_bids", "min_price", "max_price", "avg_price", "sum_price"]
        bad = []
        for k, want in ref["rows"].items():
            g = got.get(k)
            if g is None:
                continue
            if q == "q16":
                if any(str(g.get(c)) != str(v) for c, v in want.items()):
                    bad.append(k)
            elif [g.get(c) for c in q17c] != want:
                bad.append(k)
        if bad:
            errs.append(f"{q}: {len(bad)} groups differ, e.g. {[b.replace(chr(1), '/') for b in bad[:3]]}")
    elif ref.get("check") == "sum bid_count per bidder":
        sums = {}
        for r in rows:
            sums[r["bidder"]] = sums.get(r["bidder"], 0) + r["bid_count"]
        want = {json.loads(k)[0]: json.loads(v)["bid_count"] for k, v in ref["rows"].items()}
        if sums != want:
            errs.append(f"q12: per-bidder bid counts differ on {sum(1 for b in set(want) | set(sums) if sums.get(b) != want.get(b))} bidders")
    elif "keys" in ref:
        got = {canon([r[k] for k in ref["keys"]]): canon(r) for r in rows}
        if set(got) != set(ref["rows"]):
            errs.append(f"{q}: {len(got)} keys vs {len(ref['rows'])} in the exact answer")
        if ref.get("ties"):
            bad = [k for k, ok in ref["rows"].items() if k in got and got[k] not in ok]
        else:
            bad = [k for k, v in ref["rows"].items() if k in got and got[k] != v]
        if bad:
            errs.append(f"{q}: {len(bad)} keys have a different final row")
    elif "hash" in ref:
        h = [0, 0]
        for r in rows:
            d = hashlib.sha256(canon(r).encode()).digest()
            h[0] = (h[0] + int.from_bytes(d[:8], "big")) % 2**64
            h[1] = (h[1] + int.from_bytes(d[8:16], "big")) % 2**64
        by_value = False
        if ref_rows is not None and (len(rows) != ref["rows"] or f"{h[0]:016x}{h[1]:016x}" != ref["hash"]):
            from collections import Counter
            num = lambda r: canon({k: float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else v for k, v in r.items()})
            by_value = Counter(num(r) for r in rows) == Counter(num(json.loads(l)) for l in ref_rows if l.strip())
        if not by_value and (len(rows) != ref["rows"] or f"{h[0]:016x}{h[1]:016x}" != ref["hash"]):
            errs.append(f"{q}: {len(rows)} rows vs {ref['rows']} in the exact answer, or the rows differ "
                        f"(compare column names and value formats with {q}.sql: Flink JSON, TIMESTAMP(3) as 'yyyy-MM-dd HH:mm:ss[.SSS]')")
            if ref_rows is not None:
                from collections import Counter
                mine, want = Counter(canon(r) for r in rows), Counter(canon(json.loads(l)) for l in ref_rows if l.strip())
                extra, missing = list((mine - want).elements())[:5], list((want - mine).elements())[:5]
                errs.append(f"{q}: {sum((mine - want).values())} of your rows are not in the exact answer, e.g. " + "; ".join(extra))
                errs.append(f"{q}: {sum((want - mine).values())} rows of the exact answer are missing from yours, e.g. " + "; ".join(missing))
    else:
        raise ValueError(q)
    return errs
