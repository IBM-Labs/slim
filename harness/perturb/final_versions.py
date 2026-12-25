#!/usr/bin/env python3
"""usage: final_versions.py [N ...]"""
import re, sys
from pathlib import Path
X = Path(__file__).resolve().parents[2]
names = sys.argv[1:] or sorted(p.name for p in (X / 'results/agent-runs').iterdir() if re.fullmatch(r'q\d+-pert-[12]', p.name))

def kept(log):
    if not log.exists():
        return None, None
    t = log.read_text()
    m = list(re.finditer(r"KEPT (?:[0-9.]+ |none )?(\S+)", t))
    if m:
        k = re.search(r'/round(\d+)/work-final/src$', m[-1][1])
        return (int(k[1]) if k else None), 'KEPT'
    return None, ('NOT-PASSED' if 'NOT-PASSED' in t else None)

for n in names:
    d = X / 'results/agent-runs' / n
    run = re.search(r'; run ([^;]+);', (d / 'RUN.txt').read_text())[1]
    src, jar, status = d / 'src', X / 'build/pert-jars/gate' / f'{n}.jar', 'filed'
    if (d / 'src-filed').exists():
        src = d / 'src'
    for L in (X / 'build/safety-rounds' / n, X / 'build/cluster-speed' / n, X / 'build/safety-rounds' / f'{n}-sp'):
        k, v = kept(L / 'log.txt')
        if v:
            status = v
        if k is not None:
            src, jar = L / f'round{k}/work-final/src', L / f'round{k}/work-final/final.jar'
            if L.parent.name == 'cluster-speed':
                jar = L / f'final-r{k}.jar'
            rr = (L / f'run-{k}.txt').read_text().split()
            run = Path(rr[-1]).name if rr else run
    print(n, status, src, jar, run)
