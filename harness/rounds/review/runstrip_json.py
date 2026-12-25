#!/usr/bin/env python3
"""usage: runstrip_json.py OUT.json"""
import glob, json, re, statistics as st, sys
from collections import defaultdict
from pathlib import Path
B = Path(__file__).resolve().parents[3] / 'build/nexmark-cluster'
FILED = {('q15', 'agent-slim1'), ('q16', 'agent-slim2'), ('q17', 'agent-slim1')}

def runs(group, arms):
    out = []
    for p in sorted(glob.glob(str(B / group / 'results/*/summary.json'))):
        m = re.search(r'/(' + '|'.join(map(re.escape, arms)) + r')-(q\d+)-\d{4}-\d+/summary\.json$', p)
        if not m: continue
        s = json.load(open(p)); c = (s.get('exact') or {}).get('cpu_s')
        if c and s.get('flink_job_state') == 'FINISHED': out.append(dict(arm=m[1], q=m[2], cpu=c))
    return out

R = []
for g in ('runF-rc2', 'runF-rc4', 'runF-rc5'):
    R += [dict(r, g=g) for r in runs(g, ['stock', 'agent-slim1', 'agent-slim2', 'agent-w'])]
med = defaultdict(list)
for r in R:
    med[(r['g'], r['q'], r['arm'])].append(r['cpu'])
med = {k: st.median(v) for k, v in med.items()}
out = []
for r in R:
    if r['arm'] == 'stock':
        continue
    if r['arm'] == 'agent-w':
        out.append(dict(arm='agent-w', q=r['q'], cpu=r['cpu'], rel=r['cpu'] / med[(r['g'], r['q'], 'agent-slim1')]))
    elif (r['q'], r['arm']) not in FILED:
        out.append(dict(arm=r['arm'], q=r['q'], cpu=r['cpu'], rel=r['cpu'] / med[(r['g'], r['q'], r['arm'])]))
F = runs('fv1', ['agent-filed', 'stock'])
for q, arm in sorted(FILED):
    v = [r['cpu'] for r in F if r['q'] == q and r['arm'] == 'agent-filed']; m = st.median(v)
    out += [dict(arm=arm, q=q, cpu=c, rel=c / m) for c in v]
cal = [r for r in R if r['arm'] == 'stock' and r['q'] in ('q0', 'q20')] + [r for r in F if r['arm'] == 'stock' and r['q'] in ('q0', 'q20')]
for q in ('q0', 'q20'):
    v = [r['cpu'] for r in cal if r['q'] == q]; m = st.median(v)
    out += [dict(arm='stock', q=q, cpu=c, rel=c / m) for c in v]
json.dump(out, open(sys.argv[1], 'w'), indent=1)
print(len(out), 'records')
