#!/usr/bin/env python3
"""usage: dropmode_helper.py JOBDIR (the drop-mode copy: JOBDIR/src/main/java/exp2/candidate)   prints one line per file"""
import re, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'invab/dropmode'))
D = Path(sys.argv[1]) / 'src/main/java/exp2/candidate'
HELPER = re.compile(r'(?:private\s+|public\s+|protected\s+)?static\s+(?:final\s+)?IllegalStateException\s+(\w+)\s*\(\s*String\s+(\w+)\s*\)\s*\{\s*'
                    r'return\s+new\s+IllegalStateException\(\s*"guard: "\s*\+\s*\2\s*\);\s*\}')
METHOD = re.compile(r'([\w<>\[\]?]+)\s+(\w+)\s*\([^;{}]*\)\s*(?:throws [\w., ]+)?\s*\{')
KEYWORDS = {'if', 'for', 'while', 'switch', 'catch', 'synchronized', 'return', 'new', 'else', 'try', 'do'}

def call_end(t, i):
    depth, k, s = 0, i, None
    while k < len(t):
        c = t[k]
        if s:
            if c == '\\': k += 2; continue
            if c == s: s = None
        elif c in '"\'': s = c
        elif c == '(': depth += 1
        elif c == ')':
            depth -= 1
            if depth == 0: return k + 1
        k += 1
    raise ValueError('unbalanced call')

total = 0
for f in sorted(D.glob('*.java')):
    if f.name in ('Plumbing.java', 'GuardDrop.java'): continue
    t = f.read_text(); names = [m.group(1) for m in HELPER.finditer(t)]
    if not names: continue
    n = 0
    for name in names:
        pat = re.compile(r'throw\s+' + name + r'\s*\(')
        while (m := pat.search(t)):
            o = t.index('(', m.start()); e = call_end(t, o)
            assert t[e:].lstrip().startswith(';'), (f.name, t[m.start():e + 20])
            semi = t.index(';', e)
            heads = [h for h in METHOD.finditer(t, 0, m.start()) if h.group(2) not in KEYWORDS and h.group(1) not in KEYWORDS]
            assert heads, (f.name, 'no enclosing method', t[m.start():e])
            ret, meth = heads[-1].group(1), heads[-1].group(2)
            assert ret == 'void', f'{f.name}: guard site in non-void method {meth} ({ret}): needs a custom patch'
            expr = t[o + 1:e - 1]
            t = t[:m.start()] + '{ GuardDrop.report("guard: " + (' + expr + ')); return; }' + t[semi + 1:]
            n += 1
    if n:
        f.write_text(t); total += n
        print(f'{f.name}: helper {",".join(names)}: {n} guard sites rewritten (report and skip)')
if total and not (D / 'GuardDrop.java').exists():
    md = (Path(__file__).resolve().parents[1] / 'invab/dropmode/make_dropmode.py').read_text()
    q3 = "'" * 3
    (D / 'GuardDrop.java').write_text(md.split("GD = " + q3, 1)[1].split(q3, 1)[0])
print(f'helper guard sites rewritten: {total}')
