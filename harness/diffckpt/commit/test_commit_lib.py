#!/usr/bin/env python3
"""usage: test_commit_lib.py [--java READALL_JAR CONSUMER_JAR FLINK_LIB]"""
import glob
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import types

HERE = os.path.dirname(os.path.abspath(__file__))
X = os.path.abspath(os.path.join(HERE, '..', '..', '..'))
sys.path.insert(0, HERE)
import commit_lib as C
import latency_lib as L

FAILS = []

def check(cond, msg):
    print(('ok   ' if cond else 'FAIL ') + msg)
    if not cond:
        FAILS.append(msg)

def bisect(threshold_ms, noise=None):
    probes = []
    while True:
        i = C.next_interval(probes)
        if i is None:
            return probes, C.result(probes)
        ok = i >= threshold_ms if noise is None else noise(i)
        probes.append((i, ok))

def test_bisection():
    for th in (100, 500, 600, 750, 900, 1000, 1400, 2000, 2600, 3300, 4000, 5000, 7000, 9000, 10000, 12000, 18000,
               22000, 26000, 30000, 31000):
        probes, res = bisect(th)
        s, f = res['shortest_ms'], res['failed_below_ms']
        ladder = [i for i, _ in probes if i in C.LADDER]
        if th > 30000:
            check(s is None and f == 30000 and len(probes) == 1, 'threshold %d ms: not sustainable at 30 s, 1 probe' % th)
            continue
        if th <= 500:
            check(s == 500 and f is None and len(probes) == 6, 'threshold %d ms: sustainable at the floor 0.5 s in 6 probes' % th)
            continue
        check(s is not None and f is not None and f < th <= s, 'threshold %d ms: bracket (%s, %s] holds it' % (th, f, s))
        check(s / f <= C.STOP_RATIO, 'threshold %d ms: final ratio %.2f <= %.1f' % (th, s / f, C.STOP_RATIO))
        check(ladder == C.LADDER[:len(ladder)], 'threshold %d ms: the ladder is walked from the top (%s)' % (th, ladder))
        check(len(probes) - len(ladder) <= 2, 'threshold %d ms: <= 2 halvings (%d probes: %s)' % (th, len(probes), probes))
        check(all(i % C.ROUND_MS == 0 for i, _ in probes), 'threshold %d ms: intervals on the 50-ms grid' % th)
    check(C.next_interval([(30000, True), (10000, False)]) == 20000, 'after 30 s ok, 10 s failed: 20 s')
    check(C.next_interval([(30000, True), (10000, False), (20000, True)]) == 15000, 'then 15 s')
    check(C.next_interval([(30000, True), (10000, False), (20000, False)]) is None, '[20, 30]: ratio 1.5, done')
    check(C.next_interval([(30000, True), (10000, True), (5000, True), (2000, False)]) == 3500, '[2, 5]: 3.5 s')
    check(C.next_interval([(30000, True), (10000, True), (5000, True), (2000, True), (1000, True), (500, False)]) == 750,
          '[0.5, 1]: 0.75 s')
    p = [(30000, True), (10000, True), (5000, False), (7500, True)]
    check(C.bracket(p) == (7500, 5000) and C.next_interval(p) is None, 'noise-free ratio stop at 7.5/5')
    p = [(30000, True), (10000, False), (20000, True), (15000, True)]
    check(C.bracket(p) == (15000, 10000) and C.next_interval(p) is None, '[10, 15]: ratio 1.5, done')
    random.seed(3)
    for _ in range(200):
        th = random.randrange(400, 32000)
        probes, res = bisect(th, noise=lambda i: (i >= th) != (random.random() < 0.1))
        check(len(probes) <= C.MAX_PROBES and res['done'], None) if False else None
        if not (len(probes) <= C.MAX_PROBES and res['done']):
            check(False, 'noisy arm (10%% flips) terminates: %s' % probes)
    check(True, 'noisy arms (10% flipped outcomes, 200 thresholds): every bisection terminates within 9 probes')

def lag_samples(rate, dur, t0=1_000_000, lag=lambda t: 0.0):
    return [{'t': t0 + int(t * 1000), 'n': int(max(0.0, t + 0.3 - lag(t)) * rate)} for t in range(0, dur + 1, 2)]

def hist(t0, interval, dur, durations, status=None):
    out, nxt, cid, end_prev = [], t0 + interval, 1, 0
    while nxt < t0 + dur * 1000:
        trig = max(nxt, end_prev)
        d = durations(cid)
        st = (status or {}).get(cid, 'COMPLETED')
        out.append({'id': cid, 'status': st, 'trigger_timestamp': trig, 'end_to_end_duration': d,
                    'failure_message': 'declined' if st == 'FAILED' else None})
        end_prev = trig + d
        nxt += interval
        while nxt <= trig:
            nxt += interval
        cid += 1
    return out

def test_verdict():
    t0, R = 1_000_000, 100000
    s = lag_samples(R, 600, t0)
    for I, d, want, why in ((5000, 1200, True, 'checkpoints of 1.2 s at 5 s'),
                            (5000, 5200, False, 'checkpoints of 5.2 s at 5 s'),
                            (2000, 1990, True, '1.99 s at 2 s'),
                            (500, 400, True, '0.4 s at 0.5 s'),
                            (500, 700, False, '0.7 s at 0.5 s')):
        v = C.interval_verdict(s, R, 600, I, hist(t0, I, 600, lambda c: d), [(t0, 1), (t0 + 600000, 1)], t0)
        check(v['sustainable'] == want, 'verdict %s: %s %s' % (why, v['sustainable'], v['reasons'][:2]))
    v = C.interval_verdict(s, R, 600, 5000, hist(t0, 5000, 600, lambda c: 9000 if c == 3 else 1000), [], t0)
    check(v['sustainable'], 'a slow checkpoint in the first 60 s is not judged')
    v = C.interval_verdict(s, R, 600, 5000, hist(t0, 5000, 600, lambda c: 9000 if c == 30 else 1000), [], t0)
    check(not v['sustainable'] and any('longer than the interval' in r for r in v['reasons']),
          'one slow checkpoint after 60 s fails the interval: %s' % v['reasons'][:2])
    check(any('waited' in r for r in v['reasons']), 'and the trigger after it waited (back-to-back)')
    v = C.interval_verdict(s, R, 600, 5000, hist(t0, 5000, 600, lambda c: 1000, {40: 'FAILED'}), [], t0)
    check(not v['sustainable'] and any('failed' in r for r in v['reasons']), 'a declined checkpoint fails the interval')
    v = C.interval_verdict(s, R, 600, 5000, hist(t0, 5000, 600, lambda c: 1000),
                           [(t0 + 30000, 1), (t0 + 70000, 1), (t0 + 300000, 2)], t0)
    check(not v['sustainable'] and any('counted by Flink' in r for r in v['reasons']),
          'a failure counted by Flink without a history entry fails the interval')
    v = C.interval_verdict(s, R, 600, 5000, hist(t0, 5000, 600, lambda c: 1000), [(t0 + 30000, 1), (t0 + 599000, 1)], t0)
    check(v['sustainable'], 'the start-up failure (before the window) is not judged')
    lagging = lag_samples(R, 600, t0, lag=lambda t: max(0.0, (t - 100) * 0.05))
    v = C.interval_verdict(lagging, R, 600, 5000, hist(t0, 5000, 600, lambda c: 1000), [], t0)
    check(not v['sustainable'] and any('lag criterion' in r for r in v['reasons']),
          'a job that falls behind (lag slope 0.05) fails: %s' % v['reasons'][:1])
    v = C.interval_verdict(s, R, 600, 5000, hist(t0, 5000, 600, lambda c: 1000), [], t0, failed='RESTARTING')
    check(not v['sustainable'], 'a restarting job fails')
    h = [x for x in hist(t0, 5000, 600, lambda c: 1000) if x['id'] != 50]
    v = C.interval_verdict(s, R, 600, 5000, h, [], t0)
    check(v['invalid'] and not v['sustainable'], 'a gap in the checkpoint ids makes the run invalid: %s' % v['invalid'])
    h = hist(t0, 5000, 600, lambda c: 1000)
    h[-1] = dict(h[-1], status='IN_PROGRESS')
    v = C.interval_verdict(s, R, 600, 5000, h, [], t0, now_ms=h[-1]['trigger_timestamp'] + 2000)
    check(v['sustainable'], 'the in-progress checkpoint at the end, 2 s old, is not judged')
    v = C.interval_verdict(s, R, 600, 5000, h, [], t0, now_ms=h[-1]['trigger_timestamp'] + 9000)
    check(not v['sustainable'], 'an in-progress checkpoint 9 s old at a 5-s interval fails')
    check(C.early_stop(hist(t0, 5000, 300, lambda c: 1000), [], t0, 5000, t0 + 300000) is None, 'no early stop when fine')
    e = C.early_stop(hist(t0, 5000, 300, lambda c: 6000 if c == 20 else 1000), [], t0, 5000, t0 + 300000)
    check(e is not None and 'took' in e, 'early stop on a checkpoint longer than the interval: %s' % e)
    check(C.early_stop(hist(t0, 5000, 300, lambda c: 6000 if c == 5 else 1000), [], t0, 5000, t0 + 300000) is None,
          'no early stop for the settling period')
    e = C.early_stop(hist(t0, 5000, 300, lambda c: 1000, {30: 'FAILED'}), [], t0, 5000, t0 + 300000)
    check(e is not None and 'failed' in e, 'early stop on a failed checkpoint: %s' % e)

def fake_run(d, kind, arm, q, rate, interval, ts, sustainable=True, valid=True):
    p = os.path.join(d, 'commit-%s-%s-%s-r%d-i%d-%s' % (kind, arm, q, rate, interval, ts))
    os.makedirs(p)
    json.dump({'valid': valid, 'interval_verdict': {'sustainable': sustainable, 'reasons': [] if sustainable else ['x']},
               'latency': {'p50_ms': interval / 2.0, 'p99_ms': interval * 1.0, 'rows': 10}},
              open(os.path.join(p, 'summary.json'), 'w'))

def test_decide():
    d = tempfile.mkdtemp()
    q, R = 'q9', 99000
    rs = C.runs(d)
    check(C.decide(rs, 'lat', 'stock', q) == 30000, 'lat: runs at 30 s when none exists')
    fake_run(d, 'lat', 'stock', q, R, 30000, '1129-010000', sustainable=True, valid=False)
    check(C.decide(C.runs(d), 'lat', 'stock', q) == 30000, 'lat: an invalid run is repeated')
    fake_run(d, 'lat', 'stock', q, R, 30000, '1129-011500')
    rs = C.runs(d)
    check(str(C.decide(rs, 'lat', 'stock', q)).startswith('skip'), 'lat: skipped once a valid run exists (resume)')
    check(C.decide(rs, 'probe', 'stock', q, 1) == 10000, 'probe 1: the 30-s latency run is the 30-s probe, next 10 s')
    fake_run(d, 'probe', 'stock', q, R, 10000, '1129-013000', sustainable=False)
    rs = C.runs(d)
    check(str(C.decide(rs, 'probe', 'stock', q, 1)).startswith('skip'), 'probe 1: skipped when done (resume)')
    check(C.decide(rs, 'probe', 'stock', q, 2) == 20000, 'probe 2: 20 s')
    check(str(C.decide(rs, 'final', 'stock', q)).startswith('skip: bisection'), 'final: waits for the bisection')
    fake_run(d, 'probe', 'stock', q, R, 20000, '1129-014500', sustainable=True)
    fake_run(d, 'probe', 'stock', q, R, 15000, '1129-020000', sustainable=False)
    rs = C.runs(d)
    check(str(C.decide(rs, 'probe', 'stock', q, 4)).startswith('skip: bisection'), 'probe 4: bisection done ([15, 20])')
    check(C.decide(rs, 'final', 'stock', q) == 20000, 'final: at the shortest sustainable interval, 20 s')
    fake_run(d, 'final', 'stock', q, R, 20000, '1129-021500')
    check(str(C.decide(C.runs(d), 'final', 'stock', q)).startswith('skip'), 'final: skipped once done (resume)')
    fake_run(d, 'lat', 'agent-v7adiff', q, R, 30000, '1129-011600')
    fake_run(d, 'probe', 'agent-v7adiff', q, R, 10000, '1129-013100', sustainable=False)
    fake_run(d, 'probe', 'agent-v7adiff', q, R, 20000, '1129-014600', sustainable=False)
    rs = C.runs(d)
    check(str(C.decide(rs, 'final', 'agent-v7adiff', q)).startswith('skip: shortest interval'), 'final: none at 30 s')
    tab = C.table(rs)
    check(tab[q]['stock']['bisection']['shortest_ms'] == 20000 and tab[q]['stock']['final']['p50_ms'] == 10000,
          'report: stock shortest 20 s, latency there from its final run')
    check(tab[q]['agent-v7adiff']['final']['interval_ms'] == 30000, 'report: v7adiff latency at its shortest = the 30-s run')
    check(tab[q]['stock']['invalid_runs'] == ['commit-lat-stock-q9-r99000-i30000-1129-010000'], 'report: lists invalid runs')
    print(C.report_text(tab, C.across({'q9': tab[q], 'q20': tab[q]})))
    lines = C.queue('q9')
    cl = [l.split() for l in lines if l.startswith('commit ')]
    check([x[2] for x in cl[:3]] == C.ARMS and [x[2] for x in cl[3:6]] == C.ARMS[::-1], 'queue: arms interleaved ABC, CBA')
    check(sum(1 for x in cl if x[1] == 'probe') == 3 * (2 * C.MAX_PROBES - 1), 'queue: %d probe lines per arm' % (2 * C.MAX_PROBES - 1))
    check(all(x[4] == '99000' for x in cl), 'queue: the fixed rate 99000 on every line')
    shutil.rmtree(d)

def test_java(readall, consumer, flink_lib):
    d = tempfile.mkdtemp()
    src = os.path.join(HERE, 'test', 'exp2', 'readall', 'CommitCheck.java')
    cp = ':'.join([consumer, readall, os.path.join(flink_lib, '*')])
    r = subprocess.run(['javac', '-nowarn', '-cp', cp, '-d', d, src], capture_output=True, text=True)
    check(r.returncode == 0, 'CommitCheck compiles ' + r.stderr[-600:])
    if r.returncode:
        return
    r = subprocess.run(['java', '-cp', d + ':' + cp, 'exp2.readall.CommitCheck', d], capture_output=True, text=True)
    check(r.returncode == 0, 'CommitCheck runs ' + (r.stdout + r.stderr)[-1500:])
    if r.returncode:
        return
    exp = json.load(open(os.path.join(d, 'expected.json')))
    print('     (CommitCheck: %s)' % r.stdout.strip().replace('\n', '; '))
    sl = []
    for f in glob.glob(os.path.join(d, 'max', 'lat-*.txt')):
        sl += L.parse_lat_file(open(f).read())[1]
    lat = L.lat_summary(sl, exp['max']['from'], exp['max']['to'], 1000)
    for k in ('p50', 'p99'):
        e = exp['max'][k]
        check(abs(lat[k + '_ms'] - e) <= max(1, e / 64.0), 'q20-like latency at commit %s %.1f ms vs exact %d' % (k, lat[k + '_ms'], e))
    check(lat['rows'] == exp['max']['rows'], 'q20-like rows in the window %d == %d' % (lat['rows'], exp['max']['rows']))
    deps = [L.parse_lat_file(open(f).read())[3] for f in sorted(glob.glob(os.path.join(d, 'minute', 'lat-*.txt')))]
    m = exp['minute']
    v = L.virtual_delay(deps, m['rate'], m['base'], m['from'], m['to'], tail_ms=m['tail'], share=1.0)
    check(v is not None and 0 <= v['mean_ms'] - m['mean'] <= 55, 'q16-like per-bid mean %.1f ms vs exact %.1f (+ <= 50 ms)'
          % (v['mean_ms'] if v else -1, m['mean']))
    check(v is not None and abs(v['p50_ms'] - m['p50']) <= 60 and abs(v['p99_ms'] - m['p99']) <= 60,
          'q16-like per-bid p50/p99 %s/%s ms vs exact %s/%s' % (v and v['p50_ms'], v and v['p99_ms'], m['p50'], m['p99']))
    shutil.rmtree(d)

def test_sink():
    import commit_run as R
    nxq = os.path.join(X, '..', 'opt', 'nexmark-v2ref', 'nexmark-flink', 'src', 'main', 'resources')
    if not os.path.isdir(os.path.join(nxq, 'queries')):
        print('skip sink test: no Nexmark checkout at %s' % nxq)
        return
    for q, keyed in (('q9', 'upsert-kafka'), ('q16', 'upsert-kafka'), ('q20', "'kafka'")):
        a = types.SimpleNamespace(query=q, sql_dir=os.path.join(X, 'harness', 'sql'), nexmark_home=nxq, interval_ms=2000,
                                  flink_home='/f')
        t = R.sink_sql(a, 'commit-lat-stock-%s-r1-i2000-1129-000000' % q)
        check("'sink.transactional-id-prefix' = 'commit-lat-stock-%s-r1-i2000-1129-000000'" % q in t and keyed in t,
              '%s: exactly-once %s sink, prefix = the run' % (q, keyed))
        sc = R.schema_of(t)
        check(sc.startswith('ROW<') and ('TIMESTAMP(3)' in sc or q == 'q16') and 'VARCHAR' not in sc,
              '%s: consumer schema %s...' % (q, sc[:60]))
        spec = R.T.LAT_SPEC[q]
        need = spec.get('fields', '').split(',') if spec['mode'] == 'max' else [spec['key'], spec['day'], spec['minute'], spec['count']]
        need = [x for f in need for x in f.split(',') if x]
        check(all('`%s`' % f in sc for f in need), '%s: the schema has the trigger fields %s' % (q, need))
        lines = R.stock_lines(a, R.T.generator('lat', 99000), 'commit-x')
        check(lines[0] == "SET 'pipeline.name' = 'commit-x';" and lines[1] == "SET 'execution.checkpointing.interval' = '2000ms';",
              '%s: stock statements start with the run name and the interval' % q)
        check(sum('INSERT INTO' in l for l in lines) == 1 and "'connector' = 'blackhole'" not in '\n'.join(lines),
              '%s: one INSERT, no blackhole sink' % q)
        check("'wallclock-event-time' = 'true'" in '\n'.join(lines), '%s: the lat mode generator (wall-clock event time)' % q)

def test_rates():
    import rates
    for q, grp in C.RATE_SOURCES.items():
        d = os.path.join(X, 'results', 'runs', grp, 'results')
        if not glob.glob(os.path.join(d, 'mst-stock-*')):
            print('skip rate check of %s: no %s' % (q, d))
            continue
        m = rates.mst(rates.runs(d), 'stock', q)
        r = int(round(0.5 * m['mst'] / L.STEP) * L.STEP)
        check(r == C.RATES[q], '%s: 0.5 x stock MST from %s = %d == the plan\'s %d' % (q, grp, r, C.RATES[q]))

if __name__ == '__main__':
    sys.path.insert(0, os.path.join(X, 'harness', 'latency'))
    test_bisection()
    test_verdict()
    test_decide()
    test_sink()
    test_rates()
    if '--java' in sys.argv:
        i = sys.argv.index('--java')
        test_java(*sys.argv[i + 1:i + 4])
    print('%d failed' % len(FAILS))
    sys.exit(1 if FAILS else 0)
