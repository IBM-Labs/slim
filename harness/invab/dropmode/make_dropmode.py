#!/usr/bin/env python3
"""usage: make_dropmode.py OUTDIR"""
import re, shutil, sys
from pathlib import Path
X = Path('/REPO'); OUT = Path(sys.argv[1])
JOBS = sys.argv[2].split(',')
GD = '''package exp2.candidate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Drop mode (review pass 3 experiment): a guard sets the violating record aside and reports it instead of stopping.
 *  The report goes to the TaskManager log (FLINK_LOG_DIR), where the gate also finds the guards' stop messages. */
final class GuardDrop {
    private static final Logger LOG = LoggerFactory.getLogger(GuardDrop.class);

    private GuardDrop() {}

    static void report(String message) {
        LOG.warn("GUARD-DROP {}", message);
    }
}
'''
THROW = re.compile(r'throw new IllegalStateException\(("guard: .*?)\);', re.S)

def sub_exact(text, old, new, n=1):
    assert text.count(old) == n, (old[:60], text.count(old)); return text.replace(old, new)

def custom(job, name, t):
    return t

log = []
for job in JOBS:
    src = X / 'results/agent-runs' / job / 'src/main/java/exp2/candidate'; dst = OUT / job / 'src/main/java/exp2/candidate'
    if dst.parent.exists(): shutil.rmtree(OUT / job)
    shutil.copytree(src, dst)
    n = 0
    for f in sorted(dst.glob('*.java')):
        if f.name == 'Plumbing.java': continue
        t = f.read_text(); t0 = t
        t = custom(job, f.name, t)
        k = len(THROW.findall(t)); n += k + (t0.count('"guard: ') - t.count('throw new IllegalStateException("guard: ') - k if t != t0 and False else 0)
        t = THROW.sub(lambda m: '{ GuardDrop.report(' + m.group(1) + '); return; }', t)
        if t != t0: f.write_text(t); log.append(f'{job} {f.name}: {t0.count(chr(34)+"guard: ")} guard messages, {k} generic sites')
    left = [str(f) for f in dst.glob('*.java') if 'throw new IllegalStateException("guard: ' in f.read_text()]
    assert not left, left
    if any('GuardDrop.report' in f.read_text() for f in dst.glob('*.java')): (dst / 'GuardDrop.java').write_text(GD)
print('\n'.join(log))
