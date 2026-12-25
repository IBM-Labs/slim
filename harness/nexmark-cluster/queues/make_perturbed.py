#!/usr/bin/env python3
"""usage: make_perturbed.py QUERY:ATTEMPTS ...   e.g. q19:ab q20:ab q4:ab q5:ab q7:ab"""
import sys
FAST = {'q5', 'q7', 'q4'}
print('# perturbed generator: stock, perturbed-data jobs, standard-data job, on one cluster')
for arg in sys.argv[1:]:
    q, att = arg.split(':')
    jobs = [f'agent-pert{"12"["ab".index(a)] if a in "ab" else a}' for a in att] + ['agent-std']
    mid = jobs + jobs[::-1]
    mid = mid * (2 if q in FAST else 1)
    print(f'# {q}\ntmconf ref\nagent-w {q}\nstock {q}')
    for j in mid: print(f'{j} {q}')
    print(f'stock {q}')
