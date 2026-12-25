#!/usr/bin/env python3
"""usage: dropmode_helper_any.py JOBDIR [PROBED]   (JOBDIR: the drop-mode copy, JOBDIR/src/main/java/exp2/candidate; PROBED:
       comma list of the correctness invariants the probes break)                         prints one line per file"""
import re, sys
from pathlib import Path
D = Path(sys.argv[1]) / 'src/main/java/exp2/candidate'
HELPER = re.compile(r'static\s+(?:final\s+)?IllegalStateException\s+(\w+)\s*\([^)]*\)\s*\{')
METHOD = re.compile(r'([\w<>\[\]?]+)\s+(\w+)\s*\([^;{}]*\)\s*(?:throws [\w., ]+)?\s*\{')
KEYWORDS = {'if', 'for', 'while', 'switch', 'catch', 'synchronized', 'return', 'new', 'else', 'try', 'do'}

def block_end(t, i):
    depth, k, s = 0, i, None
    while k < len(t):
        c = t[k]
        if s:
            if c == '\\': k += 2; continue
            if c == s: s = None
        elif c in '"\'': s = c
        elif c == '{': depth += 1
        elif c == '}':
            depth -= 1
            if depth == 0: return k + 1
        k += 1
    raise ValueError('unbalanced block')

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

files = [f for f in sorted(D.glob('*.java')) if f.name not in ('Plumbing.java', 'GuardDrop.java')]
REPORT = re.compile(r'\{ GuardDrop\.report\(("guard: .*?)\); return; \}', re.S)
for f in files:
    t = f.read_text(); out, pos, nrev = [], 0, 0
    for m in REPORT.finditer(t):
        heads = [h for h in METHOD.finditer(t, 0, m.start()) if h.group(2) not in KEYWORDS and h.group(1) not in KEYWORDS]
        if heads and heads[-1].group(1) != 'void':
            out.append(t[pos:m.start()] + 'throw new IllegalStateException(' + m.group(1) + ');'); pos = m.end(); nrev += 1
    if nrev:
        f.write_text(''.join(out) + t[pos:]); print(f'{f.name}: {nrev} guard sites in non-void methods keep their stop')
names = set()
for f in files:
    t = f.read_text()
    names |= {m.group(1) for m in HELPER.finditer(t) if 'new IllegalStateException("guard: ' in t[m.end() - 1:block_end(t, m.end() - 1)]}
SITE = re.compile(r'throw\s+((?:\w+\.)?(?:' + '|'.join(sorted(names)) + r'))\s*\(') if names else None
total = 0
for f in files:
    t = f.read_text(); n = 0
    while SITE and (m := SITE.search(t)):
        o = t.index('(', m.start()); e = call_end(t, o)
        assert t[e:].lstrip().startswith(';'), (f.name, t[m.start():e + 20])
        semi = t.index(';', e)
        heads = [h for h in METHOD.finditer(t, 0, m.start()) if h.group(2) not in KEYWORDS and h.group(1) not in KEYWORDS]
        assert heads, (f.name, 'no enclosing method', t[m.start():e])
        ret, meth = heads[-1].group(1), heads[-1].group(2)
        assert ret == 'void', f'{f.name}: guard site in non-void method {meth} ({ret}): needs a custom patch'
        t = t[:m.start()] + '{ GuardDrop.report(' + t[m.start() + len('throw'):e].strip() + '.getMessage()); return; }' + t[semi + 1:]
        n += 1
    if n:
        f.write_text(t); total += n
        print(f'{f.name}: helpers {",".join(sorted(names))}: {n} guard sites rewritten (report and skip)')
if total and not (D / 'GuardDrop.java').exists():
    md = (Path(__file__).resolve().parents[1] / 'invab/dropmode/make_dropmode.py').read_text()
    q3 = "'" * 3
    (D / 'GuardDrop.java').write_text(md.split("GD = " + q3, 1)[1].split(q3, 1)[0])
print(f'any-signature helper guard sites rewritten: {total}')

def stmt_end(t, i):
    depth, k, s = 0, i, None
    while k < len(t):
        c = t[k]
        if s:
            if c == '\\': k += 2; continue
            if c == s: s = None
        elif c in '"\'': s = c
        elif c in '([{': depth += 1
        elif c in ')]}': depth -= 1
        elif c == ';' and depth == 0: return k + 1
        k += 1
    raise ValueError('unterminated statement')

THROWANY = re.compile(r'\bthrow\s+')
nany = 0
for f in files:
    t = f.read_text(); pos, n = 0, 0
    while (m := THROWANY.search(t, pos)):
        e = stmt_end(t, m.end()); expr = t[m.end():e - 1].strip()
        heads = [h for h in METHOD.finditer(t, 0, m.start()) if h.group(2) not in KEYWORDS and h.group(1) not in KEYWORDS]
        if '"guard: ' in expr and heads and heads[-1].group(1) == 'void':
            new = '{ GuardDrop.report((' + expr + ').getMessage()); return; }'
            t = t[:m.start()] + new + t[e:]; pos = m.start() + len(new); n += 1
        else:
            pos = e
    if n:
        f.write_text(t); nany += n; print(f'{f.name}: {n} in-place guard stops rewritten (report and skip)')
if nany and not (D / 'GuardDrop.java').exists():
    md = (Path(__file__).resolve().parents[1] / 'invab/dropmode/make_dropmode.py').read_text()
    q3 = "'" * 3
    (D / 'GuardDrop.java').write_text(md.split("GD = " + q3, 1)[1].split(q3, 1)[0])
print(f'in-place guard stops rewritten: {nany}')
PROBED = set(sys.argv[2].split(',')) if len(sys.argv) > 2 and sys.argv[2] else None
left, kept = [], []
for f in files:
    t = f.read_text()
    pos = 0
    while (m := THROWANY.search(t, pos)):
        e = stmt_end(t, m.end()); expr = t[m.end():e - 1]; pos = e
        if '"guard: ' not in expr:
            continue
        lits = set(re.findall(r'"guard: (\w+)[:"]', expr))
        (kept if PROBED is not None and lits and not (lits & PROBED) else left).append(f'{f.name}: {" ".join(expr.split())[:80]}')
    if SITE and SITE.search(t):
        left.append(f'{f.name}: throw {SITE.search(t).group(1)}(...)')
if kept:
    print('guard stops kept (no probe breaks them): ' + '; '.join(kept))
if left:
    print('guard stops left (needs a custom patch): ' + '; '.join(left)); sys.exit(2)
