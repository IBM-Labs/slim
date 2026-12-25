#!/usr/bin/env python3
"""usage: compare_checksums.py RESULTS_DIR... [--json OUT.json]   (RESULTS_DIR: build/nexmark-cluster/GROUP/results)"""
import json, re, sys
from pathlib import Path

args = sys.argv[1:]
out_json = None
if "--json" in args:
    i = args.index("--json"); out_json = args[i + 1]; del args[i:i + 2]
NOTE = {"q12": "processing-time windows: output depends on timing", "q10": "stock writes files (no readall checksum)"}
WINDOWED = {"q5", "q7", "q8", "q11"}
runs = []
for d in args:
    for r in sorted(Path(d).iterdir()):
        m = re.fullmatch(r"(check-stock|stock|agent(?:-[a-z0-9]+)?)-(q\d+)(?:-w\d+)?-\d{4}-\d{6}", r.name)
        if not m or not (r / "checksum.json").exists():
            continue
        ck = json.loads((r / "checksum.json").read_text())
        det = (r / "determinism").read_text().strip() if (r / "determinism").exists() else ""
        runs.append({"arm": m.group(1), "q": m.group(2), "run": str(r), "name": r.name, "ck": ck, "det": det})

def key(x):
    c = x["ck"]
    return (c.get("rows"), c.get("hash"))

def deterministic(x):
    return "jar: deterministic" in x["det"] and "-Dnexmark.seed=" in x["det"]

rows, bad = [], 0
for q in sorted({x["q"] for x in runs}, key=lambda s: int(s[1:])):
    refs = [x for x in runs if x["q"] == q and x["arm"] == "check-stock" and x["ck"].get("complete")]
    slim = [x for x in runs if x["q"] == q and x["arm"].startswith("agent")]
    note = NOTE.get(q, "windowed: split-late records may differ between correct runs" if q in WINDOWED else "")
    ref = refs[0] if refs else None
    if len({key(x) for x in refs}) > 1:
        note = (note + "; " if note else "") + f"the {len(refs)} stock runs differ among themselves"
    for s in slim:
        c = s["ck"]
        if ref is None:
            v = "no stock reference"
        elif not c.get("complete"):
            v = "incomplete: " + "; ".join(c.get("notes", []))[:80]
        elif not (deterministic(s) and deterministic(ref) and s["det"].split(" jar:")[0] == ref["det"].split(" jar:")[0]):
            v = "not comparable (generator not deterministic, or another seed/base time)"
        else:
            eq = key(s) == key(ref)
            fh = c.get("full_hash") and ref["ck"].get("full_hash")
            if fh:
                eq = eq and c["full_hash"] == ref["ck"]["full_hash"]
            v = ("equal" if eq else "DIFFERS") + (" (full hash too)" if fh else "")
            bad += not eq and q not in NOTE and q not in WINDOWED
        rows.append({"q": q, "slim": s["name"], "stock": ref["name"] if ref else None, "slim_rows": c.get("rows"),
                     "slim_hash": c.get("hash"), "stock_rows": ref["ck"].get("rows") if ref else None,
                     "stock_hash": ref["ck"].get("hash") if ref else None, "verdict": v, "note": note})
print("| Query | SLIM run | rows | hash | stock (check-stock) rows | hash | verdict | note |")
print("|---|---|---|---|---|---|---|---|")
for r in rows:
    print(f"| {r['q']} | {r['slim']} | {r['slim_rows']} | {r['slim_hash']} | {r['stock_rows']} | {r['stock_hash']} | {r['verdict']} | {r['note']} |")
if out_json:
    Path(out_json).write_text(json.dumps(rows, indent=1))
sys.exit(1 if bad else 0)
