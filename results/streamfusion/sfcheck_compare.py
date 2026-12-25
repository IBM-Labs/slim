#!/usr/bin/env python3
"""usage: sfcheck_compare.py RESULTS"""
import glob, json, re, sys
runs = {}
for d in sorted(glob.glob(f'{sys.argv[1]}/check-stock-q*')):
    q = re.search(r'check-stock-(q\d+)-', d)[1]
    try:
        cfg = open(f'{d}/flink-config.yaml').read(); c = json.load(open(f'{d}/checksum.json'))
    except Exception as e:
        continue
    b = re.search(r'state\.backend\.type:\s*(\S+)', cfg)[1]
    eng = 'sf' if 'Native' in b else '2.2' if b == 'rocksdb' else '2.3'
    sub = ''
    for f in glob.glob(f'{d}/flink-logs/*'):
        m = re.search(r'substituted (\d+) of (\d+)', open(f, errors='ignore').read())
        if m: sub = m[0]; break
    runs.setdefault(q, {})[eng] = (c.get('rows') or c.get('count'), c.get('full_hash'), c.get('complete'), sub, d.split('/')[-1])
for q in sorted(runs, key=lambda x: int(x[1:])):
    r = runs[q]; a, b = r.get('2.2'), r.get('sf')
    if not (a and b): print(q, 'incomplete', r); continue
    ok = a[0] == b[0] and a[1] == b[1] and a[1] is not None
    print(f"{q:4} {'exact' if ok else 'WRONG'}  rows {a[0]} / {b[0]}  hash {str(a[1])[:16]} / {str(b[1])[:16]}  complete {a[2]}/{b[2]}  sf: {b[3]}  ({a[4]}, {b[4]})")
