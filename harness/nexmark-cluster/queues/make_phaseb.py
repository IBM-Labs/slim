#!/usr/bin/env python3
"""usage: make_phaseb.py NAME Q [Q ...] [--growth Q:W,W ...]"""
import sys
from pathlib import Path
H = Path(__file__).resolve().parents[1]
V = {'q3': ['tuned', 'heap', 'ttl'], 'q4': ['tuned', 'ttl', 'rewrite'], 'q5': ['tuned', 'heap'], 'q7': ['tuned', 'rewrite'],
     'q8': ['tuned', 'heap'], 'q9': ['tuned', 'ttl', 'rewrite'], 'q11': ['tuned', 'heap'], 'q12': ['tuned', 'heap'],
     'q15': ['tuned', 'heap', 'ttl'], 'q16': ['tuned', 'ttl'], 'q17': ['tuned', 'heap', 'ttl'], 'q18': ['tuned', 'ttl'],
     'q19': ['tuned', 'ttl'], 'q20': ['tuned', 'ttl'], 'q23': ['tuned', 'ttl']}
CHEAP = {'q3', 'q5', 'q7', 'q8', 'q11', 'q12', 'q15', 'q0', 'q1', 'q2', 'q10', 'q14', 'q21', 'q22'}
args = sys.argv[1:]; name = args.pop(0)
growth = []
if '--growth' in args:
    i = args.index('--growth'); growth = args[i + 1:]; args = args[:i]
out = [f'# phase B queue {name} (harness/nexmark-cluster/queues/make_phaseb.py)']
for q in args:
    out.append(f'# {q}')
    fw = ['stock', 'agent-v61', 'agent-v62', 'agent', 'agent-a0'] + [f'stock-{v}' for v in V.get(q, [])]
    bw = ['agent-a0', 'agent', 'agent-v62', 'agent-v61', 'stock']
    out += [f'{a} {q}' for a in fw + bw]
    if q in CHEAP:
        out += [f'{a} {q}' for a in ['agent-v61', 'agent-v62', 'agent', 'agent', 'agent-v62', 'agent-v61']]
for g in growth:
    q, ws = g.split(':')
    out.append(f'# state growth {q}')
    out += [f'agent-v61 {q} {w}' for w in ws.split(',')]
(H / 'queues' / f'{name}.txt').write_text('\n'.join(out) + '\n')
print(name, sum(1 for l in out if not l.startswith('#')), 'runs')
