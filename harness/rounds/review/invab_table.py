#!/usr/bin/env python3
"""usage: invab_table.py RESULTS_DIR"""
import glob, json, os, statistics, sys, re
R = {}
for f in glob.glob(f"{sys.argv[1]}/*/summary.json"):
    m = re.match(r"(stock|agent-inv-(?:none|D|U)|agent-slim[12])-(q\d+)-\d{4}-\d{6}$", os.path.basename(os.path.dirname(f)))
    if not m: continue
    s = json.load(open(f)); c = (s.get("exact") or {}).get("cpu_s")
    st = (s.get("state_at_warmup_end") or {}).get("checkpointed_size")
    if c and not s.get("aborted"): R.setdefault(m.group(2), {}).setdefault(m.group(1), []).append((c, st or 0))
arms = ["stock", "agent-inv-none", "agent-inv-D", "agent-inv-U", "agent-slim1", "agent-slim2"]
print(f"{'q':4} " + " ".join(f"{a.replace('agent-',''):>18}" for a in arms) + "   (CPU s / state MB, medians)")
for q in sorted(R, key=lambda q: int(q[1:])):
    if "agent-inv-none" not in R[q]: continue
    row = []
    for a in arms:
        v = R[q].get(a)
        row.append(f"{statistics.median(x[0] for x in v):7.1f}/{statistics.median(x[1] for x in v)/1e6:8.1f}" if v else f"{'-':>18}")
    print(f"{q:4} " + " ".join(f"{x:>18}" for x in row))
