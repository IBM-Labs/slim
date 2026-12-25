#!/usr/bin/env python3
import argparse
import json
import os
import re
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
for _d in (os.path.dirname(HERE), os.path.join(HERE, '..', '..', 'latency')):
    if os.path.exists(os.path.join(_d, 'timed_run.py')):
        sys.path.insert(0, _d)
sys.path.insert(0, HERE)
import timed_run as T
import latency_lib as L
import commit_lib as C

log = T.log

def kafka(a, tool, *args, timeout=120):
    return subprocess.run([os.path.join(a.kafka_home, 'bin', tool), '--bootstrap-server', a.bootstrap] + list(args),
                          capture_output=True, text=True, timeout=timeout)

def topics(a):
    r = kafka(a, 'kafka-topics.sh', '--list')
    return [t for t in r.stdout.split() if t] if r.returncode == 0 else None

def topic_create(a, name):
    r = kafka(a, 'kafka-topics.sh', '--create', '--topic', name, '--partitions', str(a.partitions),
              '--replication-factor', '1')
    return r.returncode == 0, (r.stdout + r.stderr).strip()[-400:]

def topic_delete(a, name):
    r = kafka(a, 'kafka-topics.sh', '--delete', '--topic', name)
    return r.returncode == 0

def insert_of(text):
    i = text.find('INSERT INTO')
    return ' '.join(text[i:].replace(';', ' ').split()) if i >= 0 else None

def sink_sql(a, topic):
    text = open(os.path.join(a.sql_dir, a.query + '-kafka.sql')).read()
    nx = open(os.path.join(a.nexmark_home, 'queries', a.query + '.sql')).read()
    if insert_of(text) != insert_of(nx):
        raise RuntimeError('the INSERT of %s-kafka.sql differs from Nexmark\'s %s.sql' % (a.query, a.query))
    for opt in ("'sink.delivery-guarantee' = 'exactly-once'", "'properties.transaction.timeout.ms' = '900000'",
                "'sink.transactional-id-prefix' = '${OUT_TOPIC}'", "'properties.bootstrap.servers' = 'localhost:9092'"):
        if opt not in text:
            raise RuntimeError('%s-kafka.sql: no %s' % (a.query, opt))
    return text.replace('${OUT_TOPIC}', topic)

def schema_of(sink_text):
    m = re.search(r'CREATE TABLE\s+\S+\s*\((.*?)\)\s*WITH\s*\(', sink_text, re.S)
    cols = []
    for line in m.group(1).split('\n'):
        line = line.strip().rstrip(',')
        if not line or line.startswith('--') or line.upper().startswith('PRIMARY KEY'):
            continue
        name, typ = line.split(None, 1)
        typ = typ.strip()
        if typ.upper() == 'VARCHAR':
            typ = 'STRING'
        cols.append('`%s` %s' % (name.strip('`'), typ))
    return 'ROW<%s>' % ', '.join(cols)

def stock_lines(a, gen, topic):
    lines = T.stock_sql(a, gen)
    qtext = open(os.path.join(a.nexmark_home, 'queries', a.query + '.sql')).read()
    if '${' in qtext:
        raise RuntimeError('%s.sql has variables' % a.query)
    ql = qtext.split('\n')
    if lines[-len(ql):] != ql:
        raise RuntimeError('stock_sql: the query file is not the last statement block')
    lines = lines[:-len(ql)]
    assert lines[0].startswith("SET 'pipeline.name'")
    lines[0] = "SET 'pipeline.name' = '%s';" % topic
    lines.insert(1, "SET 'execution.checkpointing.interval' = '%dms';" % a.interval_ms)
    return lines + sink_sql(a, topic).split('\n')

def submit(a, gen, topic):
    if a.arm == 'stock':
        sql = stock_lines(a, gen, topic)
        open(os.path.join(a.out, 'submitted.sql'), 'w').write('\n'.join(sql) + '\n')
        p = subprocess.run([os.path.join(a.flink_home, 'bin/sql-client.sh'), 'embedded'], input='\n'.join(sql) + '\n',
                           capture_output=True, text=True, timeout=600)
        out = p.stdout + p.stderr
        m = re.search(r'Job ID: ([A-Za-z0-9]{32})', out)
    else:
        jar = a.jar or os.path.join(a.nx, 'agent-jars', '%s-%s.jar' % (a.arm, a.query))
        main = a.main or 'exp2.candidate.%sJob' % a.query.capitalize()
        cmd = [os.path.join(a.flink_cli_home, 'bin/flink'), 'run', '-d',
               '-Dexecution.checkpointing.interval=%dms' % a.interval_ms,
               '-C', 'file://' + os.path.join(a.flink_home, 'lib/nexmark-flink-0.3-SNAPSHOT.jar'),
               '-c', main, jar, '--job-name', topic, '--source', 'nexmark', '--sink', 'kafka', '--output-topic', topic,
               '--events', '0', '--stop-at', '-1', '--keep-alive', 'false']
        env = dict(os.environ, BENCH_NEXMARK_TPS=str(gen['tps']),
                   BENCH_NEXMARK_MAX_EMIT_SPEED=str(gen['max_emit_speed']).lower(),
                   BENCH_NEXMARK_WALLCLOCK_EVENT_TIME=str(gen['wallclock_event_time']).lower())
        open(os.path.join(a.out, 'submitted.cmd'), 'w').write(
            ' '.join('%s=%s' % (k, env[k]) for k in sorted(env) if k.startswith('BENCH_NEXMARK_')) + ' ' + ' '.join(cmd) + '\n')
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=600, env=env)
        out = p.stdout + p.stderr
        m = re.search(r'JobID ([A-Za-z0-9]{32})', out)
    open(os.path.join(a.out, 'submit.out'), 'w').write(out)
    if not m:
        raise RuntimeError('no job id in the submission output (submit.out)')
    return m.group(1)

def proc_stat():
    f = open('/proc/stat').readline().split()[1:]
    v = [int(x) for x in f]
    idle = v[3] + (v[4] if len(v) > 4 else 0)
    return sum(v), sum(v) - idle

def proc_cpu_s(pid):
    try:
        f = open('/proc/%d/stat' % pid).read().rsplit(')', 1)[1].split()
        return (int(f[11]) + int(f[12])) / float(os.sysconf('SC_CLK_TCK'))
    except Exception:
        return None

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--kind', required=True, choices=sorted(C.KINDS))
    ap.add_argument('--arm', required=True)
    ap.add_argument('--query', required=True)
    ap.add_argument('--rate', type=int, required=True)
    ap.add_argument('--interval-ms', type=int, required=True)
    ap.add_argument('--out', required=True)
    ap.add_argument('--duration', type=int)
    ap.add_argument('--warmup', type=int)
    ap.add_argument('--nx', default='/home/ec2-user/nx')
    ap.add_argument('--rest')
    ap.add_argument('--hosts', help="file with the TaskManager hosts, or 'local'")
    ap.add_argument('--tm-cpu')
    ap.add_argument('--flink-home', default=os.environ.get('FLINK_HOME'))
    ap.add_argument('--flink-cli-home', default=os.environ.get('FLINK_CLI_HOME'))
    ap.add_argument('--nexmark-home')
    ap.add_argument('--jar')
    ap.add_argument('--main')
    ap.add_argument('--kafka-home')
    ap.add_argument('--bootstrap', default='localhost:9092')
    ap.add_argument('--partitions', type=int, default=8)
    ap.add_argument('--consumer-jar')
    ap.add_argument('--sql-dir')
    ap.add_argument('--consumer-heap', default='4g')
    ap.add_argument('--poll', type=float, default=0.25)
    ap.add_argument('--ckpt-poll', type=float, default=1.0)
    ap.add_argument('--no-early-stop', action='store_true')
    a = ap.parse_args()
    a.hosts = a.hosts or os.path.join(a.nx, 'hosts')
    a.tm_cpu = a.tm_cpu or os.path.join(a.nx, 'tm_cpu.sh')
    a.nexmark_home = a.nexmark_home or os.path.join(a.nx, 'nexmark')
    a.flink_cli_home = a.flink_cli_home or os.path.join(a.nx, 'flink-cli')
    a.kafka_home = a.kafka_home or os.path.join(a.nx, 'kafka')
    a.consumer_jar = a.consumer_jar or os.path.join(HERE, 'commit-consumer.jar')
    a.sql_dir = a.sql_dir or os.path.join(HERE, 'sql')
    if not a.rest:
        a.rest = 'http://%s:8081' % open(os.path.join(a.nx, 'hosts')).readline().strip()
    kind = C.KINDS[a.kind]
    duration = a.duration or kind['duration_s']
    warmup = a.warmup if a.warmup is not None else kind['warmup_s']
    os.makedirs(a.out, exist_ok=True)
    rest, hosts = T.Rest(a.rest), T.Hosts(a)
    gen = T.generator('lat', a.rate)
    run = os.path.basename(os.path.normpath(a.out))
    topic = re.sub(r'[^A-Za-z0-9._-]', '-', run)
    I = a.interval_ms
    meta = {'mode': 'commit', 'kind': a.kind, 'arm': a.arm, 'query': a.query, 'rate': a.rate, 'interval_ms': I,
            'duration_s': duration, 'warmup_s': warmup, 'generator': gen, 'run': run, 'topic': topic,
            'transactional_id_prefix': topic, 'partitions': a.partitions}
    log('run', json.dumps(meta))
    invalid = []

    subprocess.run(['pkill', '-f', 'exp2[.]readall[.]CommitConsumer'], capture_output=True)
    if topics(a) is None:
        r = subprocess.run(['bash', os.path.join(HERE, 'commit_vm.sh'), 'kafka-start'], capture_output=True, text=True,
                           env=dict(os.environ, NX=a.nx), timeout=300)
        log('the broker did not answer; kafka-start:', (r.stdout + r.stderr).strip()[-300:])
        meta['broker_restarted'] = True
    for t in topics(a) or []:
        if t.startswith('commit-'):
            log('deleting a leftover topic', t, topic_delete(a, t))
    ok, msg = topic_create(a, topic)
    log('topic', topic, ok, msg)
    if not ok:
        invalid.append('topic not created: ' + msg)

    spec = dict(T.LAT_SPEC[a.query], job=topic, run=run, slice_ms=T.SLICE_MS)
    spec_path = os.path.join(a.out, 'commit-spec.properties')
    open(spec_path, 'w').write(''.join('%s=%s\n' % kv for kv in spec.items()))
    meta['lat_spec'] = spec
    sink_text = sink_sql(a, topic)
    schema = schema_of(sink_text)
    meta['consumer_schema'] = schema
    cdir, stopf = os.path.join(a.out, 'commit'), os.path.join(a.out, 'consumer.stop')
    ccmd = ['java', '-Xmx' + a.consumer_heap, '-cp', a.consumer_jar + ':' + os.path.join(a.flink_home, 'lib', '*'),
            'exp2.readall.CommitConsumer', '--bootstrap', a.bootstrap, '--topic', topic, '--spec', spec_path,
            '--schema', schema, '--out', cdir, '--stop', stopf, '--max-s', str(duration + 1800)]
    open(os.path.join(a.out, 'consumer.cmd'), 'w').write(' '.join(ccmd) + '\n')
    cons = subprocess.Popen(ccmd, stdout=open(os.path.join(a.out, 'consumer.out'), 'w'), stderr=subprocess.STDOUT) if ok else None
    broker_pid = None
    try:
        broker_pid = int(open(os.path.join(a.kafka_home, 'kafka.pid')).read().split()[0])
    except Exception:
        pass

    samples, history, inprog, details, failed_counts = [], {}, {}, {}, []
    host = []
    sf = open(os.path.join(a.out, 'samples.jsonl'), 'w')
    jid, last_n, t_first, failed, last_ck, last_host, par, early, job_interval = None, None, None, None, 0, 0, None, None, None
    cpu_marks = {}
    t_submit = int(time.time() * 1000)
    try:
        if invalid:
            raise RuntimeError(invalid[-1])
        jid = submit(a, gen, topic)
        meta.update(job_id=jid, submitted_ms=t_submit)
        log('job', jid)
        for _ in range(60):
            try:
                cfg = rest.get('/jobs/%s/checkpoints/config' % jid)
                job_interval = cfg.get('interval')
                meta['job_checkpoint_config'] = cfg
                break
            except Exception:
                time.sleep(1)
        if job_interval != I:
            invalid.append('job checkpoint interval %s ms, not %d ms' % (job_interval, I))
            raise RuntimeError(invalid[-1])
        while True:
            if os.path.exists(os.path.join(a.out, 'aborted')):
                failed = 'aborted (vm_run.sh health check)'
                break
            try:
                job = rest.get('/jobs/' + jid)
            except Exception as e:
                log('rest error', repr(e))
                time.sleep(1)
                continue
            now = int(time.time() * 1000)
            state = job['state']
            if state in ('FAILED', 'CANCELED', 'FINISHED', 'FAILING', 'RESTARTING', 'CANCELLING'):
                failed = state
                break
            sv = T.source_vertex(job)
            if sv is not None:
                par = sv['parallelism']
                n = sv['metrics'].get('read-records', 0) or sv['metrics'].get('write-records', 0)
                if n and n != last_n:
                    s = {'t': now, 'n': n, 'sink': job['vertices'][-1]['metrics'].get('read-records'),
                         'bp': sv['metrics'].get('accumulated-backpressured-time'),
                         'busy': sv['metrics'].get('accumulated-busy-time'),
                         'idle': sv['metrics'].get('accumulated-idle-time')}
                    s['cpu'] = hosts.cpu()
                    s['t_cpu'] = int(time.time() * 1000)
                    samples.append(s)
                    sf.write(json.dumps(s) + '\n')
                    sf.flush()
                    last_n = n
                    if t_first is None:
                        t_first = now
                        log('first records at', now, 'n', n)
            if now - last_host >= 5000:
                last_host = now
                tot, busy = proc_stat()
                host.append((now, tot, busy))
                if t_first is not None:
                    for name, at in (('start', t_first + warmup * 1000), ('end', t_first + duration * 1000)):
                        if name not in cpu_marks and now >= at:
                            cpu_marks[name] = (now, proc_cpu_s(broker_pid) if broker_pid else None,
                                               proc_cpu_s(cons.pid) if cons else None)
            if now - last_ck >= a.ckpt_poll * 1000:
                last_ck = now
                try:
                    c = rest.get('/jobs/%s/checkpoints' % jid)
                    failed_counts.append((now, c['counts']['failed']))
                    inprog = {}
                    for h in c.get('history', []):
                        if h['status'] in ('COMPLETED', 'FAILED'):
                            history[h['id']] = h
                            slow = h['status'] == 'FAILED' or h['end_to_end_duration'] > 0.5 * I
                            if slow and h['id'] not in details and len(details) < 100:
                                try:
                                    details[h['id']] = rest.get('/jobs/%s/checkpoints/details/%d' % (jid, h['id']))
                                except Exception:
                                    details[h['id']] = None
                        else:
                            inprog[h['id']] = h
                except Exception as e:
                    log('checkpoint stats error', repr(e))
                if a.kind == 'probe' and not a.no_early_stop:
                    early = C.early_stop(list(history.values()) + list(inprog.values()), failed_counts, t_first, I, now)
                    if early:
                        log('early stop:', early)
                        break
            if t_first is not None and now - t_first >= (duration + T.LAT_TAIL_S) * 1000:
                break
            if t_first is None and now - t_submit > 600000:
                failed = 'no records after 600 s'
                break
            time.sleep(a.poll)
    except Exception as e:
        log('run error', repr(e))
        if not invalid:
            invalid.append('harness: ' + repr(e)[:300])
    finally:
        sf.close()
        t_end = int(time.time() * 1000)
        open(stopf, 'w').write(str(t_end) + '\n')
        if jid:
            for path, name in (('/jobs/' + jid, 'job.json'), ('/jobs/%s/exceptions' % jid, 'exceptions.json'),
                               ('/jobs/%s/config' % jid, 'job-config.json'),
                               ('/jobs/%s/checkpoints' % jid, 'checkpoints-last.json')):
                try:
                    json.dump(rest.get(path), open(os.path.join(a.out, name), 'w'))
                except Exception:
                    pass
            for _ in range(300):
                try:
                    st = rest.get('/jobs/' + jid)['state']
                    if st in ('CANCELED', 'FAILED', 'FINISHED'):
                        break
                    rest.patch('/jobs/%s?mode=cancel' % jid)
                except Exception:
                    pass
                time.sleep(0.2)
        crc = None
        if cons:
            try:
                crc = cons.wait(timeout=300)
            except subprocess.TimeoutExpired:
                cons.kill()
                crc = 'killed'
        meta['topic_deleted'] = topic_delete(a, topic) if ok else None
        json.dump({'history': [history[k] for k in sorted(history)], 'in_progress_last': [inprog[k] for k in sorted(inprog)],
                   'details': details, 'failed_counts': failed_counts},
                  open(os.path.join(a.out, 'checkpoints.json'), 'w'))

    out = dict(meta, failed=failed, early_stop=early, first_records_ms=t_first, ended_ms=t_end, parallelism=par,
               samples=len(samples), job_interval_ms=job_interval, consumer_exit=crc)
    hist = [history[k] for k in sorted(history)]
    if t_first is not None:
        m0, m1 = t_first + warmup * 1000, t_first + duration * 1000
        out['checkpoints'] = L.ckpt_stats(hist)
        out['throughput'] = L.window_rate(samples, t_first, m1)
        out['throughput_measured'] = L.window_rate(samples, m0, m1)
        out['checkpoints_measured'] = L.ckpt_stats([h for h in hist if h.get('trigger_timestamp', 0) <= m1], m0)
        out['source_backpressured_measured'] = L.backpressure(samples, par, m0, m1)
        sl = L.slope([(x, y) for x, y in L.lag_series(samples, a.rate) if x >= warmup])
        out['source_lag_slope_measured_window'] = round(sl, 5) if sl is not None else None
    v = C.interval_verdict(samples, a.rate, duration, I, hist + [inprog[k] for k in sorted(inprog)], failed_counts,
                           t_first, failed=failed, now_ms=t_end)
    if early:
        v['reasons'].insert(0, 'stopped early: ' + early)
        v['sustainable'] = False
    invalid += v.get('invalid', [])
    out['interval_verdict'] = v
    if t_first is not None:
        hw = [x for x in host if t_first + warmup * 1000 <= x[0] <= t_first + duration * 1000]
        kh = {}
        if len(hw) >= 2:
            kh['busy_mean'] = round((hw[-1][2] - hw[0][2]) / float(hw[-1][1] - hw[0][1]), 4)
            kh['busy_max_5s'] = round(max((b[2] - a_[2]) / float(b[1] - a_[1]) for a_, b in zip(hw, hw[1:]) if b[1] > a_[1]), 4)
        if 'start' in cpu_marks and 'end' in cpu_marks:
            (s0, b0, c0), (s1, b1, c1) = cpu_marks['start'], cpu_marks['end']
            dt = (s1 - s0) / 1000.0
            kh['broker_cores'] = round((b1 - b0) / dt, 3) if b0 is not None and b1 is not None and dt else None
            kh['consumer_cores'] = round((c1 - c0) / dt, 3) if c0 is not None and c1 is not None and dt else None
        out['kafka_host'] = kh
    cj = os.path.join(cdir, 'consumer.json')
    if os.path.exists(cj):
        out['consumer'] = json.load(open(cj))
        if not out['consumer'].get('drained'):
            invalid.append('consumer did not drain the topic')
        if out['consumer'].get('parse_errors'):
            invalid.append('consumer: %d records not decoded' % out['consumer']['parse_errors'])
    elif cons:
        invalid.append('consumer wrote no consumer.json (exit %s)' % crc)
    if t_first is not None and os.path.isdir(cdir):
        slices, counters, headers, deps = [], [], [], []
        for f in sorted(os.listdir(cdir)):
            if f.startswith('lat-'):
                h, s, c, dp = L.parse_lat_file(open(os.path.join(cdir, f)).read())
                headers += h
                slices += s
                deps.append(dp)
                if c:
                    counters.append(c[-1])
        lo = t_first + warmup * 1000
        lo = lo - lo % T.SLICE_MS + T.SLICE_MS
        hi = min(t_first + duration * 1000, t_end)
        lat = L.lat_summary(slices, lo, hi, T.SLICE_MS)
        lat['partitions'] = len(headers)
        lat['counters'] = {k: sum(c.get(k, 0) for c in counters)
                           for k in ('rows', 'counted', 'measured', 'retractions', 'no_time', 'first_seen', 'no_advance')}
        lat['definition'] = T.LAT_SPEC[a.query]
        lat['visible_time'] = 'min(first LSO poll with LSO > offset, receive time), read_committed'
        if T.LAT_SPEC[a.query]['mode'] == 'minute':
            base, resid = L.estimate_base(samples, a.rate)
            lat['base_time_ms'] = base
            lat['base_time_residual_ms'] = resid
            lat['per_bid'] = L.virtual_delay(deps, a.rate, base, lo, hi)
        out['latency'] = lat
        lat['no_time_share'] = lat['counters']['no_time'] / max(1, lat['counters']['rows'])
        if a.kind in ('lat', 'final', 'smoke') and not lat['rows'] and not (lat.get('per_bid') or {}).get('bids_sampled'):
            invalid.append('no latency measured in the window')
    elif t_first is None and not invalid:
        invalid.append('the job emitted no records (%s)' % failed)
    out['invalid'] = invalid
    out['valid'] = not invalid
    json.dump(out, open(os.path.join(a.out, 'summary.json'), 'w'), indent=1)
    brief = {k: out.get(k) for k in ('kind', 'arm', 'query', 'rate', 'interval_ms', 'failed', 'early_stop', 'valid')}
    brief['sustainable'] = v.get('sustainable')
    print(json.dumps(brief))

if __name__ == '__main__':
    main()
