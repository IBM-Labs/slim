#!/usr/bin/env python3
"""usage: fig_json.py OUT.json"""
import collections, glob, json, re, statistics as st, sys
from pathlib import Path
C = Path(__file__).resolve().parents[1] / 'runs'
def runs(group, keep):
    r = collections.defaultdict(list)
    for d in sorted(glob.glob(f'{C}/{group}/results/*')):
        m = re.match(r'.*/(stock|agent-[a-z0-9]+)-(q\d+)-1208-(\d{4})', d)
        if not m or not keep(m.group(2), int(m.group(3))): continue
        s = json.load(open(d + '/summary.json')); c = (s.get('exact') or {}).get('cpu_s')
        if c is not None and s.get('flink_job_state') == 'FINISHED':
            r[(m.group(2), m.group(1))].append(c)
    return r
pc1 = runs('pc1', lambda q, t: (t < 510) != (q == 'q20'))
pc2 = runs('pc2', lambda q, t: q == 'q4')
out = {}
for q in ['q7', 'q5', 'q19', 'q20', 'q4']:
    s = st.median(pc1[(q, 'stock')]); e = {'cluster': 'pc1', 'stock': s, 'stock_runs': pc1[(q, 'stock')]}
    for a in ['agent-pert1', 'agent-pert2', 'agent-std']:
        src, ss = (pc2, st.median(pc2[(q, 'stock')])) if (q, a) == ('q4', 'agent-pert1') else (pc1, s)
        v = src.get((q, a))
        if v: e[a] = {'cpu': st.median(v), 'gain': ss / st.median(v), 'runs': v} | ({'cluster': 'pc2', 'stock': ss} if src is pc2 else {})
    out[q] = e
json.dump(out, open(sys.argv[1], 'w'), indent=1)
for q, e in out.items(): print(q, {a: round(e[a]['gain'], 1) for a in e if a.startswith('agent')})
