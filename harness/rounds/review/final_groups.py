#!/usr/bin/env python3
"""usage: final_groups.py   (from the repo root)"""
import re
from pathlib import Path
B = Path('build/nexmark-cluster')
RE4 = {'q4', 'q9', 'q20', 'q16', 'q17'}
CAL = {'rc4': ['stock-q0-1203-201741', 'stock-q20-1203-202002'], 'rc5': ['stock-q0-1204-110022', 'stock-q20-1204-110242']}
def link(out, name, t):
    (out / name).unlink(missing_ok=True); (out / name).symlink_to(t.resolve())
def fresh(g):
    out = B / g / 'results'; out.mkdir(parents=True, exist_ok=True)
    for p in out.iterdir(): p.unlink()
    return out
qof = lambda n: re.match(r'(?:agent-(?:slim[12]s?|w)|agent-slim[12]r\d)-(q\d+)-', n)
r5 = sorted(p.name for p in (B / 'rc5/results').iterdir())
q15_rc5 = any(n.startswith('agent-slim1s-q15-') for n in r5)
moved = RE4 | {'q23'} | ({'q15'} if q15_rc5 else set())
out = fresh('runF-rc2')
for p in sorted((B / 'runB-rc2/results').iterdir()):
    m = qof(p.name)
    if m and m[1] in moved and not (re.search(r'-q\d+-w\d+-', p.name) and m[1] not in RE4): continue
    link(out, p.name, p)
print('runF-rc2', len(list(out.iterdir())), 'links')
GROW = []
for n in sorted(p.name for p in (B / 'rc5/results').iterdir()):
    m = re.match(r'agent-(slim[12]s)-(q4|q9|q20)-(w\d+-\d{4}-\d{6})$', n)
    if m: GROW.append((f"agent-{m[1].replace('s', '')}-{m[2]}-{m[3]}", B / 'rc5/results' / n))
PF = Path('build/profiles-final'); PF.mkdir(exist_ok=True)
for p in PF.iterdir(): p.unlink()
NEWP = {re.match(r'agent-p-(q\d+)-', n)[1]: n for n in sorted(p.name for p in (B / 'rc5/results').iterdir()) if n.startswith('agent-p-') and (B / 'rc5/results' / n / 'profile.collapsed').exists()}
for p in sorted(Path('build/profiles-fig').iterdir()):
    m = re.match(r'agent-p-(q\d+)-', p.name)
    if m and m[1] in NEWP: continue
    link(PF, p.name, p)
for q, n in NEWP.items(): link(PF, n, B / 'rc5/results' / n)
print('profiles-final', len(list(PF.iterdir())), 'links (rc5:', ' '.join(sorted(NEWP)), ')')
for c, qs in (('rc4', RE4), ('rc5', {'q23'} | ({'q15'} if q15_rc5 else set()))):
    out = fresh(f'runF-{c}'); src = B / c / 'results'
    names = sorted(p.name for p in src.iterdir())
    first = {}
    for n in names:
        m = re.match(r'agent-slim[12]s?-(q\d+)-(\d{4}-\d{6})$', n)
        if m and m[1] in qs and (c != 'rc5' or m[1] != 'q23' or n.endswith(('-1204-115747', '-1204-120110', '-1204-120406', '-1204-120703'))):
            first[m[1]] = min(first.get(m[1], '9'), m[2])
    warm = {}
    for n in names:
        m = re.match(r'agent-w-(q\d+)-(\d{4}-\d{6})$', n)
        if m and m[1] in first and m[2] < first[m[1]]: warm[m[1]] = n
    for n in names:
        m = re.match(r'agent-(slim[12]s?|w)-(q\d+)-(\d{4}-\d{6})$', n)
        if not m or m[2] not in qs: continue
        if m[1] == 'w' and warm.get(m[2]) != n: continue
        if c == 'rc5' and m[2] == 'q23' and not n.endswith(tuple(['-1204-115426', '-1204-115747', '-1204-120110', '-1204-120406', '-1204-120703'])): continue
        arm = {'slim1s': 'slim1', 'slim2s': 'slim2'}.get(m[1], m[1])
        link(out, f'agent-{arm}-{m[2]}-{m[3]}', src / n)
    for s in CAL[c]: link(out, s, src / s)
    if c == 'rc5':
        for name, t in GROW: link(out, name, t)
    print(f'runF-{c}', len(list(out.iterdir())), 'links')
