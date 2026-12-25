#!/usr/bin/env python3
"""usage: calib_check.py RESULTS_DIR...   (the first stock-q0 / stock-q20 run of each dir = its calibration); exit 1 if any fails"""
import glob, json, os, sys
LIMIT = 0.05
X = os.path.dirname(os.path.abspath(__file__)) + "/../.."
main = {r["q"]: r["stock"]["cpu"] for r in json.load(open(f"{X}/paper/data/main.json"))}
bad = 0
for d in sys.argv[1:]:
    out = []
    for q in ("q0", "q20"):
        runs = sorted(glob.glob(f"{d}/stock-{q}-[0-9]*/summary.json"), key=lambda f: f.split("-")[-2] + f.split("-")[-1])
        if not runs:
            out.append(f"{q} missing"); bad += 1; continue
        c = json.load(open(runs[0]))["exact"]["cpu_s"]; dev = c / main[q] - 1; ok = abs(dev) <= LIMIT; bad += not ok
        out.append(f"{q} {c:.1f} ({dev:+.1%}) {'ok' if ok else 'OVER 5%'}")
    print(f"{d}: " + "; ".join(out))
sys.exit(1 if bad else 0)
