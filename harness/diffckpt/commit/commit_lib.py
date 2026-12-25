#!/usr/bin/env python3
"""Shared logic of the commit-latency harness (README.md):
the fixed rates, the run kinds, the sustainability criterion of a checkpoint interval, the interval bisection, the
per-run decisions for the queue, the queue itself and the report. Pure functions over recorded data, used on the
master VM (commit_run.py) and in the pod (cluster.sh commit, measure_commit.sh); unit-checked by test_commit_lib.py.

  commit_lib.py next RESULTS KIND ARM Q [K]    interval (ms) of the next run of that queue line, or 'skip: REASON'
  commit_lib.py queue Q [--arms A,B,C] [--smoke]   the queue of one query (cluster.sh queue lines 'commit ...')
  commit_lib.py report RESULTS... [--json OUT]     per query and arm: latency at commit, shortest interval; across
                                                   queries: geometric means and ranges
  commit_lib.py smoke-check RESULTS Q          PASS/FAIL checks of the smoke runs (exit 1 on a FAIL)
  commit_lib.py rate Q                         the fixed rate of Q (0.5 x stock's MST)
RESULTS = build/nexmark-cluster/GROUP/results, with run directories commit-KIND-ARM-Q-rRATE-iINTERVAL-TIMESTAMP/."""
import glob
import json
import math
import os
import re
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
for _d in (os.path.dirname(_HERE), os.path.join(_HERE, '..', '..', 'latency')):
    if os.path.exists(os.path.join(_d, 'latency_lib.py')):
        sys.path.insert(0, _d)
sys.path.insert(0, _HERE)
import latency_lib as L

RATES = {'q16': 141000, 'q9': 99000, 'q20': 134000}
RATE_SOURCES = {'q16': 'lat-q16', 'q9': 'dq9', 'q20': 'dq20'}
ARMS = ['stock', 'agent-v7adiff', 'agent-v7bdiff']

def arms_in(rs):
    seen = {r['arm'] for r in rs}
    return [a for a in ARMS if a in seen] + sorted(seen - set(ARMS))
MAIN_INTERVAL_MS = 30000
LADDER = [30000, 10000, 5000, 2000, 1000, 500]
KINDS = {
    'lat': {'interval_ms': MAIN_INTERVAL_MS, 'duration_s': 780, 'warmup_s': 180},
    'probe': {'interval_ms': None, 'duration_s': 600, 'warmup_s': L.SETTLE_S},
    'final': {'interval_ms': None, 'duration_s': 780, 'warmup_s': 180},
    'smoke': {'interval_ms': 5000, 'duration_s': 150, 'warmup_s': 30},
    'long': {'interval_ms': MAIN_INTERVAL_MS, 'duration_s': 7380, 'warmup_s': 180},
}

SETTLE_S = L.SETTLE_S
SPACING_SLACK_MS = 100
STOP_RATIO = 1.5
ROUND_MS = 50
REST_CACHE_MS = 3000
MAX_PROBES = 9

def interval_verdict(samples, rate, duration_s, interval_ms, history, failed_counts, t_first, failed=None,
                     settle_s=SETTLE_S, now_ms=None):
    reasons, invalid = [], []
    lag = L.mst_verdict(samples, rate, duration_s, failed=failed)
    reasons += ['lag criterion: ' + r for r in lag['reasons']]
    out = {'interval_ms': interval_ms, 'settle_s': settle_s, 'lag': lag}
    if t_first is None:
        out.update(sustainable=False, reasons=reasons + ['no records'], invalid=invalid, checkpoints={})
        return out
    t0, t1 = t_first + settle_s * 1000, t_first + duration_s * 1000
    hs = sorted((h for h in history if t0 <= h.get('trigger_timestamp', 0) <= t1), key=lambda h: h['id'])
    done = [h for h in hs if h.get('status') == 'COMPLETED']
    late, bad, stuck = [], [], []
    for h in hs:
        st = h.get('status')
        if st == 'FAILED':
            bad.append(h['id'])
            reasons.append('checkpoint %d failed: %s' % (h['id'], (h.get('failure_message') or '')[:120]))
        elif st == 'COMPLETED' and h['end_to_end_duration'] > interval_ms:
            late.append(h['id'])
        elif st == 'IN_PROGRESS' and now_ms is not None and \
                now_ms - h['trigger_timestamp'] > interval_ms + REST_CACHE_MS + SPACING_SLACK_MS:
            stuck.append(h['id'])
    if late:
        worst = max(h['end_to_end_duration'] for h in hs if h['id'] in late)
        reasons.append('%d checkpoint(s) took longer than the interval (max %d ms > %d ms)' % (len(late), worst, interval_ms))
    if stuck:
        reasons.append('checkpoint(s) %s in progress for longer than the interval' % stuck)
    waited = []
    for a, b in zip(hs, hs[1:]):
        if b['id'] == a['id'] + 1 and b['trigger_timestamp'] - a['trigger_timestamp'] > interval_ms + SPACING_SLACK_MS:
            waited.append(b['id'])
    if waited:
        reasons.append('%d trigger(s) waited for the previous checkpoint (back-to-back), first: checkpoint %d' % (
            len(waited), waited[0]))
    ids = [h['id'] for h in hs]
    if ids and ids != list(range(ids[0], ids[-1] + 1)):
        invalid.append('checkpoint history incomplete: %d of ids %d..%d' % (len(ids), ids[0], ids[-1]))
    before = [n for t, n in failed_counts if t <= t0]
    inside = [n for t, n in failed_counts if t0 < t <= t1 + 1000]
    if inside:
        base = before[-1] if before else inside[0]
        extra = inside[-1] - base
        if extra > len(bad):
            reasons.append('%d failed checkpoint(s) counted by Flink in the window (%d in the history)' % (extra, len(bad)))
    expected = (t1 - t0) // interval_ms
    if len(done) < expected - 1 and not reasons:
        reasons.append('only %d completed checkpoints in the window, %d expected' % (len(done), expected))
    d = sorted(h['end_to_end_duration'] for h in done)
    out['checkpoints'] = {'judged': len(hs), 'completed': len(done), 'failed': len(bad), 'longer_than_interval': len(late),
                          'triggers_waited': len(waited),
                          'duration_ms': {'p50': d[len(d) // 2] if d else None, 'max': d[-1] if d else None}}
    out.update(sustainable=not reasons and not invalid, reasons=reasons, invalid=invalid)
    return out

def early_stop(history, failed_counts, t_first, interval_ms, now_ms, settle_s=SETTLE_S):
    if t_first is None:
        return None
    t0 = t_first + settle_s * 1000
    hs = sorted((h for h in history if h.get('trigger_timestamp', 0) >= t0), key=lambda h: h['id'])
    for h in hs:
        if h.get('status') == 'FAILED':
            return 'checkpoint %d failed' % h['id']
        if h.get('status') == 'COMPLETED' and h['end_to_end_duration'] > interval_ms:
            return 'checkpoint %d took %d ms > %d ms' % (h['id'], h['end_to_end_duration'], interval_ms)
    for a, b in zip(hs, hs[1:]):
        if b['id'] == a['id'] + 1 and b['trigger_timestamp'] - a['trigger_timestamp'] > interval_ms + SPACING_SLACK_MS:
            return 'checkpoint %d waited for checkpoint %d' % (b['id'], a['id'])
    before = [n for t, n in failed_counts if t <= t0]
    inside = [n for t, n in failed_counts if t > t0]
    if inside and inside[-1] > (before[-1] if before else inside[0]):
        return 'Flink counted a failed checkpoint'
    return None

def bracket(probes):
    bad = [i for i, ok in probes if not ok]
    f = max(bad) if bad else None
    good = [i for i, ok in probes if ok and (f is None or i > f)]
    return (min(good) if good else None), f

def next_interval(probes):
    if len({i for i, _ in probes}) >= MAX_PROBES:
        return None
    s, f = bracket(probes)
    if s is None and f is None:
        return LADDER[0]
    if s is None:
        return None
    if f is None:
        lower = [x for x in LADDER if x < s]
        return lower[0] if lower else None
    if s / f <= STOP_RATIO:
        return None
    m = int(round((s + f) / 2.0 / ROUND_MS) * ROUND_MS)
    if m in (s, f) or any(m == i for i, _ in probes):
        return None
    return m

def result(probes):
    s, f = bracket(probes)
    return {'probes': probes, 'shortest_ms': s, 'failed_below_ms': f, 'done': next_interval(probes) is None,
            'at_floor': s == LADDER[-1] and f is None, 'not_at_top': s is None and f is not None}

RUN = re.compile(r'^commit-(lat|probe|final|smoke)-(.+)-(q\d+)-r(\d+)-i(\d+)-(\d{4}-\d{6})$')

def runs(results):
    out = []
    for d in sorted(glob.glob(os.path.join(results, 'commit-*'))):
        m = RUN.match(os.path.basename(d))
        if not m or not os.path.exists(os.path.join(d, 'summary.json')):
            continue
        try:
            s = json.load(open(os.path.join(d, 'summary.json')))
        except ValueError:
            continue
        out.append({'kind': m.group(1), 'arm': m.group(2), 'query': m.group(3), 'rate': int(m.group(4)),
                    'interval_ms': int(m.group(5)), 'ts': m.group(6), 'dir': d, 'summary': s,
                    'valid': valid_run(s)})
    return sorted(out, key=lambda r: r['ts'])

NO_TIME = re.compile(r'^\d+ rows without a trigger time$')

def valid_run(s):
    inv = s.get('invalid') or []
    return bool(s.get('valid')) or (bool(inv) and all(NO_TIME.match(x) for x in inv))

def sustainable(r):
    return bool((r['summary'].get('interval_verdict') or {}).get('sustainable'))

def probes_of(rs, arm, q):
    lat = [r for r in rs if r['kind'] == 'lat' and r['arm'] == arm and r['query'] == q and r['valid']]
    pr = [r for r in rs if r['kind'] == 'probe' and r['arm'] == arm and r['query'] == q and r['valid']]
    out = [(lat[0]['interval_ms'], sustainable(lat[0]))] if lat else []
    return out + [(r['interval_ms'], sustainable(r)) for r in pr]

def decide(rs, kind, arm, q, k=None):
    if kind == 'smoke':
        return KINDS['smoke']['interval_ms']
    if kind == 'long':
        done = [r for r in rs if r['kind'] == 'long' and r['arm'] == arm and r['query'] == q and r['valid']]
        return 'skip: %s has a long run on %s (%s)' % (arm, q, os.path.basename(done[0]['dir'])) if done else MAIN_INTERVAL_MS
    if kind == 'lat':
        done = [r for r in rs if r['kind'] == 'lat' and r['arm'] == arm and r['query'] == q and r['valid']]
        return 'skip: %s has a latency run at 30 s on %s (%s)' % (arm, q, os.path.basename(done[0]['dir'])) if done else MAIN_INTERVAL_MS
    p = probes_of(rs, arm, q)
    res = result(p)
    if kind == 'probe':
        nprobe = sum(1 for r in rs if r['kind'] == 'probe' and r['arm'] == arm and r['query'] == q and r['valid'])
        if k is not None and nprobe >= int(k):
            return 'skip: probe %s of %s on %s done (%d valid probes)' % (k, arm, q, nprobe)
        if res['done']:
            return 'skip: bisection of %s on %s done: shortest %s ms, failed at %s ms, probes %s' % (
                arm, q, res['shortest_ms'], res['failed_below_ms'], p)
        return next_interval(p)
    if kind == 'final':
        if not res['done']:
            return 'skip: bisection of %s on %s not done (probes %s)' % (arm, q, p)
        s = res['shortest_ms']
        if s is None:
            return 'skip: %s not sustainable at 30 s on %s' % (arm, q)
        if s == MAIN_INTERVAL_MS:
            return 'skip: shortest interval of %s on %s is 30 s: its latency run at 30 s gives the latency there' % (arm, q)
        fin = [r for r in rs if r['kind'] == 'final' and r['arm'] == arm and r['query'] == q and r['valid']
               and r['interval_ms'] == s]
        if fin:
            return 'skip: %s has a final run at %d ms on %s' % (arm, s, q)
        return s
    return 'skip: kind %s?' % kind

def order(i, arms):
    return arms if i % 2 == 0 else arms[::-1]

def queue(q, arms=None, smoke=False):
    arms = arms or ARMS
    rate = RATES[q]
    lines = ['# commit-latency queue (harness/diffckpt/commit/commit_lib.py queue %s): rate %d ev/s (0.5 x stock MST)'
             % (q, rate), 'tmconf ref']
    i = 0
    if smoke:
        lines.append('# %s: smoke runs (%d s at %d ms; functional check, not results)' % (
            q, KINDS['smoke']['duration_s'], KINDS['smoke']['interval_ms']))
        for a in ['stock', arms[-1]]:
            lines.append('commit smoke %s %s %d' % (a, q, rate))
        return lines + ['tmconf ref']
    lines.append('# %s: 1. latency at commit at 30 s (3 + 10 min each)' % q)
    for a in order(i, arms):
        lines.append('commit lat %s %s %d' % (a, q, rate))
    i += 1
    lines.append('# %s: 2. shortest sustainable interval: probes 1..%d (10 min; skipped once an arm\'s bisection is '
                 'done; the 30-s latency run is its 30-s probe)' % (q, MAX_PROBES - 1))
    for k in range(1, 2 * MAX_PROBES):
        for a in order(i, arms):
            lines.append('commit probe %s %s %d %d' % (a, q, rate, k))
        i += 1
    lines.append('# %s: latency at commit at the shortest sustainable interval (3 + 10 min)' % q)
    for a in order(i, arms):
        lines.append('commit final %s %s %d' % (a, q, rate))
    return lines + ['tmconf ref']

def lat_numbers(s):
    lat = s.get('latency') or {}
    pb = lat.get('per_bid') or {}
    return {'p50_ms': pb.get('p50_ms', lat.get('p50_ms')), 'p99_ms': pb.get('p99_ms', lat.get('p99_ms')),
            'mean_ms': pb.get('mean_ms', lat.get('mean_ms')), 'definition': 'per-bid' if pb else 'per-row',
            'rows': lat.get('rows'), 'negative': lat.get('negative')}

def run_row(r):
    s = r['summary']
    v = s.get('interval_verdict') or {}
    ck = (s.get('checkpoints_measured') or {})
    t = s.get('throughput_measured') or {}
    row = dict(lat_numbers(s), interval_ms=r['interval_ms'], rate=r['rate'], run=os.path.basename(r['dir']),
               sustainable=v.get('sustainable'), reasons=v.get('reasons'), failed=s.get('failed'),
               cpu_us_per_event=t.get('cpu_us_per_event'), cores=t.get('cores'),
               ckpt_ms_p50=(ck.get('duration_ms') or {}).get('p50'), ckpt_ms_max=(ck.get('duration_ms') or {}).get('max'),
               ckpt_bytes_p50=(ck.get('checkpointed_bytes') or {}).get('p50'),
               consumer_lag_p99_ms=((s.get('consumer') or {}).get('receive_minus_visible_ms') or {}).get('p99'),
               kafka_host_busy=(s.get('kafka_host') or {}).get('busy_mean'))
    return row

def table(rs):
    out = {}
    for q in sorted({r['query'] for r in rs}, key=lambda q: int(q[1:])):
        for a in [a for a in arms_in(rs) if any(r['arm'] == a and r['query'] == q for r in rs)]:
            mine = [r for r in rs if r['arm'] == a and r['query'] == q and r['valid']]
            lat = [r for r in mine if r['kind'] == 'lat']
            p = probes_of(rs, a, q)
            res = result(p)
            row = {'lat30': run_row(lat[0]) if lat else None, 'bisection': res,
                   'probes': [dict(interval_ms=r['interval_ms'], sustainable=sustainable(r),
                                   reasons=(r['summary'].get('interval_verdict') or {}).get('reasons'),
                                   early_stop=r['summary'].get('early_stop'), run=os.path.basename(r['dir']))
                              for r in mine if r['kind'] == 'probe']}
            s = res['shortest_ms']
            fin = [r for r in mine if r['kind'] == 'final' and r['interval_ms'] == s]
            row['final'] = run_row(fin[-1]) if fin else (row['lat30'] if s == MAIN_INTERVAL_MS else None)
            row['invalid_runs'] = [os.path.basename(r['dir']) for r in rs if r['arm'] == a and r['query'] == q
                                   and not r['valid'] and r['kind'] != 'smoke']
            out.setdefault(q, {})[a] = row
    return out

def gmean(xs):
    xs = [x for x in xs if x]
    return round(math.exp(sum(math.log(x) for x in xs) / len(xs)), 1) if xs else None

def across(tab):
    out = {}
    names = []
    for arms in tab.values():
        names += [a for a in arms if a not in names]
    for a in [a for a in ARMS if a in names] + sorted(set(names) - set(ARMS)):
        rows = [arms[a] for arms in tab.values() if a in arms]
        if not rows:
            continue
        def col(f):
            return [f(r) for r in rows if f(r) is not None]
        m = {}
        for name, f in (('lat30_p50_ms', lambda r: (r['lat30'] or {}).get('p50_ms')),
                        ('lat30_p99_ms', lambda r: (r['lat30'] or {}).get('p99_ms')),
                        ('shortest_interval_ms', lambda r: r['bisection']['shortest_ms']),
                        ('final_p50_ms', lambda r: (r['final'] or {}).get('p50_ms')),
                        ('final_p99_ms', lambda r: (r['final'] or {}).get('p99_ms'))):
            c = col(f)
            m[name] = {'gmean': gmean(c), 'min': min(c) if c else None, 'max': max(c) if c else None, 'n': len(c)}
        out[a] = m
    return out

def fmt_interval(res):
    s, f = res['shortest_ms'], res['failed_below_ms']
    if s is None and f is None:
        return 'no probes'
    if s is None:
        return 'not sustainable at 30 s'
    tail = '' if res['done'] else ' (bisection not done)'
    if f is None:
        return '%.2f s (sustainable at the ladder floor)%s' % (s / 1000.0, tail) if s == LADDER[-1] else '%.2f s%s' % (s / 1000.0, tail)
    return '%.2f s (%.2f s failed)%s' % (s / 1000.0, f / 1000.0, tail)

def report_text(tab, acr):
    lines = []
    for q, arms in tab.items():
        lines.append('== %s (rate %s ev/s; exactly-once Kafka sink, read_committed visibility)' % (q, RATES.get(q)))
        for a, row in arms.items():
            l30 = row['lat30'] or {}
            lines.append('  %-14s latency at commit @30 s: %s p50 %s ms, p99 %s ms, mean %s ms (%s rows; sustainable %s); '
                         '%s us/ev, ckpt p50/max %s/%s ms' % (
                             a, l30.get('definition'), l30.get('p50_ms'), l30.get('p99_ms'), l30.get('mean_ms'),
                             l30.get('rows'), l30.get('sustainable'), l30.get('cpu_us_per_event'), l30.get('ckpt_ms_p50'),
                             l30.get('ckpt_ms_max')))
            lines.append('  %-14s shortest sustainable interval: %s; probes %s' % (
                '', fmt_interval(row['bisection']),
                ', '.join('%g s %s%s' % (p['interval_ms'] / 1000.0, 'ok' if p['sustainable'] else 'FAIL',
                                          '' if p['sustainable'] else ' (%s)' % '; '.join((p['reasons'] or [])[:2]))
                          for p in row['probes'])))
            fi = row['final'] or {}
            lines.append('  %-14s latency at commit there: %s p50 %s ms, p99 %s ms, mean %s ms (%s rows; sustainable %s; '
                         'ckpt p50/max %s/%s ms)' % ('', fi.get('definition'), fi.get('p50_ms'), fi.get('p99_ms'),
                                                     fi.get('mean_ms'), fi.get('rows'), fi.get('sustainable'),
                                                     fi.get('ckpt_ms_p50'), fi.get('ckpt_ms_max')))
            if row['invalid_runs']:
                lines.append('  %-14s invalid runs (not used): %s' % ('', ' '.join(row['invalid_runs'])))
    if acr:
        lines.append('== across queries (geometric mean [min, max], n)')
        for a, m in acr.items():
            lines.append('  %-14s ' % a + '; '.join('%s %s [%s, %s] n=%d' % (k, v['gmean'], v['min'], v['max'], v['n'])
                                                    for k, v in m.items()))
    return '\n'.join(lines)

SMOKE_CHECKS = 'submitted, interval as configured, consumer drained, rows decoded, latencies plausible'

def smoke_check(rs, q):
    out = []
    sm = [r for r in rs if r['kind'] == 'smoke' and r['query'] == q]
    if not sm:
        return [(False, 'no smoke run of %s' % q)]
    for r in sm:
        s, n = r['summary'], os.path.basename(r['dir'])
        c = s.get('consumer') or {}
        lat = s.get('latency') or {}
        cnt = lat.get('counters') or {}
        pb = lat.get('per_bid')
        p50 = (pb or {}).get('p50_ms') if pb else lat.get('p50_ms')
        iv = s.get('interval_ms')
        out.append((valid_run(s), '%s: valid run (%s)' % (n, '; '.join(s.get('invalid') or []) or 'ok')))
        out.append((s.get('job_interval_ms') == iv, '%s: job checkpoint interval %s ms == %s ms' % (n, s.get('job_interval_ms'), iv)))
        out.append((bool(c.get('drained')) and not c.get('parse_errors'),
                    '%s: consumer drained %s records, %s parse errors' % (n, c.get('records'), c.get('parse_errors'))))
        out.append(((cnt.get('measured') or 0) > 0 and not cnt.get('no_time'),
                    '%s: %s rows measured, %s without a trigger time' % (n, cnt.get('measured'), cnt.get('no_time'))))
        out.append((p50 is not None and 0 <= p50 <= 3 * iv + 10000,
                    '%s: latency at commit p50 %s ms within [0, 3 x interval + 10 s]' % (n, p50)))
        out.append(((lat.get('negative') or 0) == 0, '%s: no negative latencies (%s)' % (n, lat.get('negative'))))
        ck = (s.get('interval_verdict') or {}).get('checkpoints') or {}
        out.append(((ck.get('completed') or 0) > 0, '%s: %s checkpoints completed after the settling period' % (n, ck.get('completed'))))
        out.append((s.get('topic_deleted') is True, '%s: output topic deleted' % n))
    return out

def main(argv):
    if not argv:
        sys.exit(__doc__)
    cmd = argv[0]
    if cmd == 'next':
        results, kind, arm, q = argv[1:5]
        k = argv[5] if len(argv) > 5 else None
        print(decide(runs(results), kind, arm, q, k))
    elif cmd == 'queue':
        q = argv[1]
        arms = None
        if '--arms' in argv:
            arms = argv[argv.index('--arms') + 1].split(',')
        print('\n'.join(queue(q, arms, smoke='--smoke' in argv)))
    elif cmd == 'rate':
        print(RATES[argv[1]])
    elif cmd == 'report':
        out_json = None
        a = argv[1:]
        if '--json' in a:
            i = a.index('--json')
            out_json = a[i + 1]
            a = a[:i] + a[i + 2:]
        rs = []
        for d in a:
            rs += runs(d)
        tab = table(rs)
        acr = across(tab) if len(tab) > 1 else {}
        print(report_text(tab, acr))
        if out_json:
            json.dump({'queries': tab, 'across': acr}, open(out_json, 'w'), indent=1)
    elif cmd == 'smoke-check':
        res = smoke_check(runs(argv[1]), argv[2])
        for ok, m in res:
            print(('PASS ' if ok else 'FAIL ') + m)
        sys.exit(0 if all(ok for ok, _ in res) else 1)
    else:
        sys.exit(__doc__)

if __name__ == '__main__':
    main(sys.argv[1:])
