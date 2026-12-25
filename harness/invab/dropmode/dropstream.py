#!/usr/bin/env python3
"""usage: dropstream.py STREAM BASE OUT"""
import sys
f, b, out = sys.argv[1:4]
S = open(f).read().split('\n'); B = open(b).read().split('\n')
if S and S[-1] == '': S.pop()
if B and B[-1] == '': B.pop()
if S and B and S[0] != B[0] and len(S) == len(B):
    import json
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'structured'))
    from lib import violations as V
    from lib.events import ms
    s0, b0 = json.loads(S[0].split('\t', 1)[1]), json.loads(B[0].split('\t', 1)[1])
    d = ms(V._ev(s0)['dateTime']) - ms(V._ev(b0)['dateTime'])
    sh = lambda l: l.split('\t', 1)[0] + '\t' + json.dumps(V.shift_event(json.loads(l.split('\t', 1)[1]), d), separators=(',', ':'))
    if d and d % 1000 == 0 and sh(B[0]) == S[0]:
        B = [sh(l) for l in B]
i = next((k for k in range(min(len(S), len(B))) if S[k] != B[k]), min(len(S), len(B)))
if len(S) == len(B) + 1:
    rec = S[i]; T = S[:i] + S[i + 1:]
    assert T == B, 'not a single inserted record'
elif len(S) == len(B):
    rec = B[i]; j = S.index(rec, i + 1); T = S[:j] + S[j + 1:]
    assert sorted(T) == sorted(B[:i] + B[i + 1:]), 'not a single moved record'
else:
    sys.exit(2)
open(out, 'w').write('\n'.join(T) + '\n')
print(rec)
