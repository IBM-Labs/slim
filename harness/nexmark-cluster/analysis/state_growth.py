#!/usr/bin/env python3
import glob, json, math, os, re, statistics
from pathlib import Path
R = Path(__file__).resolve().parents[3]
pts = {}
for d in glob.glob(str(R / 'results/runs/*/results/*')):
    m = re.match(r'(stock|agent(?:-[a-z0-9]+)?)-(q\d+)(?:-w(\d+))?-\d{4}-\d{6}$', os.path.basename(d))
    f = Path(d) / 'summary.json'
    if not m or not f.exists():
        continue
    s = json.loads(f.read_text()); w = int(m.group(3) or 150_000_000)
    a, b = s.get('state_at_warmup_end'), s.get('state_at_end')
    k = (m.group(2), m.group(1))
    if a and a.get('state_size'):
        pts.setdefault(k, {}).setdefault(w, []).append(a['state_size'])
    if b and b.get('state_size') and a and b['state_size'] != a['state_size'] and (s.get('flink_job_s') or 0) > 35:
        pts[k].setdefault(w + 50_000_000, []).append(b['state_size'])
def fit(p):
    xs = [math.log(n) for n in p]; ys = [math.log(statistics.median(v)) for v in p.values()]
    if len(xs) < 2 or max(p) / min(p) < 2:
        return None
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
Q = ['q4', 'q5', 'q7', 'q9', 'q11', 'q18', 'q19', 'q20']
out = ['# State growth with the stream (R3)', '',
       'Checkpointed state (MB) at n events (median over runs), from every reference-cluster run: at the warm-up end',
       '(50, 100, 150, 300 M) and, for jobs that ran long enough to checkpoint again, at the end of the measured window',
       '(+50 M). alpha: least-squares slope of log state vs log n (S ~ n^alpha). Theory: alpha ~ 1 where the plan keeps',
       'items forever, ~ 0 where their lifetime is bounded. No fit unless the points span at least 2x in n. Windowed queries',
       '(q5, q11) hold only open windows; their state follows the window, not n, so their slope is not meaningful.', '',
       '| Query | Arm | 50 M | 100 M | 150 M | 200 M | 300 M | 350 M | alpha |', '|---|---|---|---|---|---|---|---|---|']
for q in Q:
    for arm in sorted({a for (qq, a) in pts if qq == q}, key=lambda a: (a != 'stock', a)):
        p = pts[(q, arm)]
        cells = [f"{statistics.median(p[n]) / 1e6:.0f}" if n in p else '' for n in (50e6, 100e6, 150e6, 200e6, 300e6, 350e6)]
        al = None if arm.startswith('agent-lt') else fit(p)
        out.append(f"| {q} | {arm} | " + ' | '.join(cells) + f" | {al:.2f} |" if al is not None else f"| {q} | {arm} | " + ' | '.join(cells) + " | |")
out += ['', 'Lifetime-guarded jobs (agent-lt*) are not fitted: they retire closed keys only at checkpoints (every 30 s),',
        'and the 50 M and 100 M warm-ups end before the first checkpoint (12 s and 24 s), so their state there is the',
        'state before any retiring. q19 attempt 1 at 150 M (warm-up 57 s, past a checkpoint) shows the retired state.']
(R / 'results/nexmark-reference/state-growth.md').write_text('\n'.join(out) + '\n')
print('\n'.join(out[7:]))
