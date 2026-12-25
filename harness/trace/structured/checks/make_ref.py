#!/usr/bin/env python3
"""usage: make_ref.py WORK QUERY STREAM.jsonl OUT.json"""
import hashlib, json, sys
from pathlib import Path
H = Path(__file__).resolve().parents[1]; sys.path.insert(0, str(H))
from lib import algebra
from checks.stage_check import load_mod, stream
sys.path.insert(0, str(H.parents[1] / "runner")); import run as _run
UPSERT = {q: k for q, k in _run.UPSERT_KEYS.items()}
canon = lambda v: json.dumps(v, sort_keys=True, separators=(",", ":"))
W, q, src, out = Path(sys.argv[1]), sys.argv[2], sys.argv[3], Path(sys.argv[4])
A = load_mod(W / "stage1/algebra.py", "algebra_q")
rows = algebra.run(A.OPS, stream(src))
ref = {"query": q, "topic": "mutated", "source": "structured-stage1"}
if q == "q12":
    ref["keys"] = ["bidder"]; ref["check"] = "sum bid_count per bidder"
    tot = {}
    for r in rows:
        tot[r["bidder"]] = tot.get(r["bidder"], 0) + r["bid_count"]
    ref["rows"] = {canon([b]): canon({"bidder": b, "bid_count": c}) for b, c in tot.items()}
elif UPSERT.get(q):
    ref["keys"] = UPSERT[q]; ref["rows"] = {canon([r[k] for k in UPSERT[q]]): canon(r) for r in rows}
else:
    h = [0, 0]
    for r in rows:
        d = hashlib.sha256(canon(r).encode()).digest()
        h[0] = (h[0] + int.from_bytes(d[:8], "big")) % 2**64; h[1] = (h[1] + int.from_bytes(d[8:16], "big")) % 2**64
    ref["rows"] = len(rows); ref["hash"] = f"{h[0]:016x}{h[1]:016x}"
out.write_text(json.dumps(ref)); print(f"{len(rows)} rows -> {out}")
