#!/usr/bin/env python3
"""usage: trace_json.py OUT.json"""
import json, statistics, sys
from pathlib import Path
C = Path(__file__).resolve().parents[1] / 'runs'
SRC = {'t1:1': 'tx1/fetched/3.147.6.217/trace', 't2:1': 'tx1/fetched/3.140.195.168/trace',
       't2:2': 'tx1/fetched/3.140.195.168/trace', 't3:1': 'tx1/fetched/3.22.51.122/trace',
       't1:2': 'tx2/fetched/3.144.46.105/trace',
       't3:2': 'tx3/fetched-trace'}
out = {}
for qa, d in SRC.items():
    runs = {'stock': [], 'job': []}
    for line in open(C / d / 'measure.txt'):
        q, arm, _, js = line.split(' ', 3)
        if q == qa:
            runs[arm].append(json.loads(js)['cores_x_time'])
    assert len(runs['stock']) == 2 and len(runs['job']) == 2, (qa, runs)
    s, j = statistics.median(runs['stock']), statistics.median(runs['job'])
    out[qa] = {'stock': s, 'job': j, 'gain': s / j, 'runs': runs, 'source': f'results/runs/{d}/measure.txt'}
json.dump(out, open(sys.argv[1], 'w'), indent=1)
for qa in sorted(out):
    print(qa, f"{out[qa]['gain']:.1f}x")
