#!/usr/bin/env python3
"""usage: fig_json.py OUT.json"""
import json, re, sys
from pathlib import Path

R = Path(__file__).resolve().parent
PLOT = {"t4": 1, "t5": 1, "t6": 1}

def arms(report):
    rows = {}
    for line in report.read_text().splitlines():
        if not line.startswith("| ") or line.startswith("| arm") or line.startswith("|---"):
            continue
        c = [x.strip() for x in line.strip("|").split("|")]
        name = re.sub(r" \(\d+ restarted run\(s\) excluded\)", "", c[0])
        m = re.match(r"exact(?:-admitted)?, (\d+)", c[1])
        rows[name] = {"set_aside_check": int(m.group(1)) if m else None, "cpu": round(float(c[3]), 2),
                      "state_mb": float(c[6])}
    return rows

def entry(q, a):
    A = arms(R / f"{q}-{a}" / "REPORT.md")
    d = {"attempt": a, "stock_state_mb": A["stock"]["state_mb"], "stock_cpu": A["stock"]["cpu"], "L": {}}
    for L in (0, 60, 600, 3600, 86400):
        r = A.get(f"L = {L} s")
        if r is None:
            continue
        p = A.get(f"L = {L} s (periodic watermark)")
        d["L"][str(L)] = {"state_mb": r["state_mb"], "set_aside_check": r["set_aside_check"],
                          "cpu_periodic": p["cpu"] if p else None, "cpu": r["cpu"]}
    return d

out = {}
for q, a in PLOT.items():
    out[q] = entry(q, a)
    out[q]["attempts"] = {str(k): entry(q, k) for k in (1, 2)}
Path(sys.argv[1]).write_text(json.dumps(out, indent=1) + "\n")
print("wrote", sys.argv[1])
