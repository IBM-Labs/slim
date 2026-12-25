#!/usr/bin/env python3
"""usage: sql_check.py QUERY OUTPUT_TOPIC REF.json"""
import hashlib, json, subprocess, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
import run

def canon(v):
    return json.dumps(v, sort_keys=True, separators=(",", ":"))

def records(topic):
    p = subprocess.run(["java", "-cp", str(run.ORACLE), "exp2.harness.Oracle", "dump", "-", topic, "-"],
                       capture_output=True, text=True)
    if p.returncode != 0:
        raise SystemExit("dump failed: " + p.stderr[-2000:])
    for line in p.stdout.split("\n"):
        if line:
            k, _, v = line.partition("\t")
            yield k, v

def main():
    q, topic, ref = sys.argv[1], sys.argv[2], json.loads(Path(sys.argv[3]).read_text())
    errors = []
    n = 0
    if ref.get("check") == "sum bid_count per bidder":
        sums = {}
        for _, v in records(topic):
            n += 1
            row = json.loads(v)
            sums[row["bidder"]] = sums.get(row["bidder"], 0) + row["bid_count"]
        want = {json.loads(k)[0]: json.loads(v)["EXPR$1"] if "EXPR$1" in json.loads(v) else json.loads(v)["bid_count"]
                for k, v in ref["rows"].items()}
        for b, c in want.items():
            if sums.get(b) != c:
                errors.append(f"bidder {b}: counted {sums.get(b)} bids, expected {c}")
        for b in sums:
            if b not in want:
                errors.append(f"bidder {b}: not in the reference")
    elif ref.get("ties"):
        last = {}
        for _, v in records(topic):
            n += 1
            if v == "null":
                continue
            row = json.loads(v)
            last[canon([row[k] for k in ref["keys"]])] = row
        for k, ok in ref["rows"].items():
            got = last.get(k)
            if got is None or canon(got) not in ok:
                errors.append(f"key {k}: got {None if got is None else canon(got)[:200]}, expected one of {len(ok)}")
        for k in last:
            if k not in ref["rows"]:
                errors.append(f"key {k}: not in the reference")
        if ref.get("distinct_within"):
            g = ref["distinct_within"]
            seen = {}
            for row in last.values():
                bid = canon({x: y for x, y in row.items() if x != "rank_number"})
                if bid in seen.setdefault(row[g], set()):
                    errors.append(f"{g} {row[g]}: the same bid at two ranks")
                seen[row[g]].add(bid)
    elif "keys" in ref:
        last = {}
        for _, v in records(topic):
            n += 1
            if v == "null":
                continue
            row = json.loads(v)
            last[canon([row[k] for k in ref["keys"]])] = canon(row)
        for k, want in ref["rows"].items():
            if last.get(k) != want:
                errors.append(f"key {k}: got {last.get(k)}, expected {want}")
        for k in last:
            if k not in ref["rows"]:
                errors.append(f"key {k}: not in the reference")
    else:
        h = [0, 0]
        for _, v in records(topic):
            n += 1
            d = hashlib.sha256(canon(json.loads(v)).encode()).digest()
            h[0] = (h[0] + int.from_bytes(d[:8], "big")) % 2**64
            h[1] = (h[1] + int.from_bytes(d[8:16], "big")) % 2**64
        got = f"{h[0]:016x}{h[1]:016x}"
        if n != ref["rows"]:
            errors.append(f"rows: {n}, expected {ref['rows']}")
        if got != ref["hash"]:
            errors.append(f"multiset hash differs: {got} vs {ref['hash']}")
    print(f"committed records: {n}")
    if errors:
        print(f"FAIL ({len(errors)} errors)")
        for e in errors[:20]:
            print("  " + e)
        sys.exit(1)
    print("PASS")

if __name__ == "__main__":
    main()
