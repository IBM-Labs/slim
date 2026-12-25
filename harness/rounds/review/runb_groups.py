#!/usr/bin/env python3
"""usage: runb_groups.py   (from the repo root)"""
import os, re
from pathlib import Path
B, F = Path('build/nexmark-cluster'), Path('build/final-runB-results')
CAL = {'rc2': ['stock-q0-1201-203139', 'stock-q20-1201-203400'], 'rc3': ['stock-q0-1202-110020', 'stock-q20-1202-110245']}
final = {}
for l in sorted(F.iterdir()):
    t = Path(os.readlink(l)); final.setdefault('rc3' if '/rc3/' in str(t) else 'rc2', []).append(t)
link = lambda out, t: ((out / t.name).unlink(missing_ok=True), (out / t.name).symlink_to(t))
for c, runs in sorted(final.items()):
    out = B / f'runB-{c}' / 'results'; out.mkdir(parents=True, exist_ok=True)
    for t in runs: link(out, t)
    first = {}
    for t in runs:
        m = re.match(r'agent-slim[12]-(q\d+)-(\d{4}-\d{6})$', t.name)
        if m: first[m[1]] = min(first.get(m[1], '9'), m[2])
    ws = sorted(p.name for p in (B / c / 'results').glob('agent-w-q*'))
    mins = lambda s: int(s[5:7]) * 60 + int(s[7:9])
    for q, ts in sorted(first.items()):
        cand = [w for w in ws if re.fullmatch(f'agent-w-{q}-\\d{{4}}-\\d{{6}}', w) and w[-11:] < ts]
        if cand and cand[-1][-11:-7] == ts[:4] and 0 <= mins(ts) - mins(cand[-1][-11:]) <= 15:
            link(out, (B / c / 'results' / cand[-1]).resolve())
        else:
            print(f'{c} {q}: no warm-up run within 15 min before {ts}')
    for s in CAL[c]: link(out, (B / c / 'results' / s).resolve())
    print(c, len(list(out.iterdir())), 'links')
