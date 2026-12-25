#!/usr/bin/env python3
"""usage: fig_json.py OUT.json"""
import collections, glob, json, re, statistics as st, sys
from pathlib import Path
R = Path(__file__).resolve().parents[1] / 'runs/ld1/results'
runs = collections.defaultdict(list)
for d in glob.glob(f'{R}/*'):
    m = re.match(r'.*/(stock|agent-rung[0-9a]+)-(q\d+)-', d)
    if not m: continue
    s = json.load(open(d + '/summary.json')); cpu = (s.get('exact') or {}).get('cpu_s')
    if cpu is not None and s.get('flink_job_state') == 'FINISHED':
        runs[(m.group(2), m.group(1).replace('agent-rung', 'r'))].append(cpu)
out = {}
for q in ['q20', 'q3', 'q4', 'q18', 'q16', 'q19']:
    c = {k: st.median(v) for (qq, k), v in runs.items() if qq == q}
    steps = [("operators", "leave the SQL plan (plain DataStream)", c['stock'] / c['r0']),
             ("operators", "object reuse", c['r0'] / c['r1'])]
    if 'r2a' in c:
        steps += [("summary", "SLIM's summary, in Flink-managed state", c['r1'] / c['r2a']),
                  ("summary", "pre-filter / pre-aggregate before the shuffle", c['r2a'] / c['r2'])]
    else:
        steps += [("summary", "SLIM's summary, in Flink-managed state", c['r1'] / c['r2'])]
    steps += [("heap", "operator-owned state", c['r2'] / c['r3'])]
    out[q] = [{"group": g, "step": s, "factor": round(f, 3)} for g, s, f in steps]
json.dump(out, open(sys.argv[1], 'w'), indent=1)
