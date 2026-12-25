#!/usr/bin/env python3
"""Traces the paper's main table (paper/data/main.json) back to the measured runs and recomputes its aggregates.

For every query and arm (stock, the two SLIM attempts, the one-prompt agent, the plain DataStream job, the tunings), each
per-run CPU value in main.json must equal the exact Cores x Time of one run summary of that query in that arm's cluster
group (results/runs/GROUP/results/RUN/summary.json; 'runF-rc2' is group rc2; a group 'G+fv1-ratio' is G's runs times the
filed/kept CPU ratio of block fv1, results/runs/fv1). It then prints the gains (stock CPU / SLIM
CPU) and their geometric means over the stateful and the stateless queries, the numbers of the paper's Figure 1 and Table 4.
usage: scripts/check_table.py [--verbose]"""
import glob, json, math, os, re, statistics, sys
from pathlib import Path

R = Path(__file__).resolve().parents[1]
STATELESS = {'q0', 'q1', 'q2', 'q10', 'q14', 'q21', 'q22'}
verbose = '--verbose' in sys.argv


def cpu_of(summary):
    """the metric: CPU of all TaskManagers over the measured events (the /proc probe; Nexmark's own is used if absent)"""
    c = (summary.get('exact') or {}).get('cpu_s')
    return c if c is not None else summary.get('cores_x_time')


runs = {}   # (group, query) -> [cpu, ...] over FINISHED runs
fv1 = {}    # ('fv1', query, arm) -> [cpu, ...]: block fv1 (filed vs kept versions of q15-1, q16-2, q17-1)
for f in glob.glob(str(R / 'results/runs/*/results/*/summary.json')):
    g = Path(f).parts[-4]; m = re.search(r'-(q\d+)-\d{4}-\d{6}$', Path(f).parent.name)
    try:
        s = json.load(open(f))
    except ValueError:
        continue
    if m and s.get('flink_job_state', 'FINISHED') == 'FINISHED' and cpu_of(s) is not None:
        runs.setdefault((g, m.group(1)), []).append(float(cpu_of(s)))
        if g == 'fv1':
            fv1.setdefault((g, m.group(1), Path(f).parent.name.split('-' + m.group(1))[0]), []).append(float(cpu_of(s)))

table = json.load(open(R / 'paper/data/main.json'))
found = missing = 0
for row in table:
    q = row['q']
    arms = {k: v for k, v in row.items() if isinstance(v, dict) and 'runs' in v}
    arms |= {f'tuned/{k}': v for k, v in (row.get('tuned') or {}).items() if isinstance(v, dict)}
    for arm, a in arms.items():
        g = (a.get('cluster') or '').replace('runF-', '').replace('runB-', '')
        ratio = 1.0
        if g.endswith('+fv1-ratio'):
            # a filed version measured next to the kept one in block fv1: its CPU is the kept version's (group g) times
            # the filed/kept ratio of their medians in fv1 (the kept version's runs, scaled; see the row's 'note')
            g = g[:-len('+fv1-ratio')]
            fv = lambda arm: statistics.median(c for (gg, qq, aa), cs in fv1.items() if (qq, aa) == (q, arm) for c in cs)
            ratio = fv('agent-filed') / fv('agent-kept')
        pool = runs.get((g, q), [])
        for v in a.get('runs') or []:
            if any(abs(v - c * ratio) < 0.051 for c in pool):
                found += 1
            else:
                missing += 1
                print(f'not found: {q} {arm} {v} in group {g}')
print(f'{found} of {found + missing} per-run values in main.json traced to a run summary in results/runs')

gains = {'stateful': [], 'stateless': []}
for row in table:
    if not (row.get('stock') or {}).get('cpu'):
        continue
    for k in ('slim1', 'slim2'):
        c = (row.get(k) or {}).get('cpu')
        if c:
            g = row['stock']['cpu'] / c
            gains['stateless' if row['q'] in STATELESS else 'stateful'].append(g)
            if verbose:
                print(f"{row['q']} {k}: stock {row['stock']['cpu']:.1f} / {c:.1f} = {g:.1f}x")
gm = lambda xs: math.exp(statistics.fmean(map(math.log, xs)))
for cls, xs in gains.items():
    print(f'{cls}: geometric mean gain {gm(xs):.1f}x over {len(xs)} jobs ({min(xs):.1f}-{max(xs):.0f}x)')
