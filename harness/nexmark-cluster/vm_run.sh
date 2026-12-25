#!/usr/bin/env bash
set -uo pipefail
NX=/home/ec2-user/nx; source $NX/env.sh
ARM=$1; Q=$2; W=${3:-}; TS=$(date +%m%d-%H%M%S)
R=$NX/results/$ARM-$Q${W:+-w$W}-$TS; mkdir -p $R
NY=$NX/nexmark/conf/nexmark.yaml
sed -i "s/^nexmark.workload.suite.tp-200m.warmup.events.num: .*/nexmark.workload.suite.tp-200m.warmup.events.num: ${W:-150000000}/" $NY
grep '^nexmark.workload.suite.tp-200m.warmup.events.num' $NY > $R/warmup
mapfile -t HOSTS < $NX/hosts
SQ=$NX/nexmark/queries
if [[ ( $ARM == stock || $ARM == check-stock ) && $Q != q10 ]]; then
  grep -q "'connector' = 'blackhole'" $SQ/$Q.sql && sed -i "s/'connector' = 'blackhole'/'connector' = 'readall'/" $SQ/$Q.sql
fi
$HADOOP_HOME/bin/hdfs dfs -rm -r -f -skipTrash '/checkpoints/*' > /dev/null 2>&1
for p in $(jps -l | awk '$2=="com.github.nexmark.flink.Benchmark" || $2=="com.github.nexmark.flink.JarQueryRunnerV2" {print $1}'); do kill $p; done
MASTER=${HOSTS[0]}
cancel_running() {
  for j in $(curl -s http://$MASTER:8081/jobs/overview | python3 -c "import json,sys;print(' '.join(x['jid'] for x in json.load(sys.stdin)['jobs'] if x['state'] in ('RUNNING','CREATED','RESTARTING','INITIALIZING')))"); do
    curl -s -X PATCH "http://$MASTER:8081/jobs/$j?mode=cancel" > /dev/null
  done
}
cancel_running
for i in $(seq 60); do
  n=$(curl -s http://$MASTER:8081/overview | python3 -c "import json,sys;print(json.load(sys.stdin)['jobs-running'])")
  [[ $n == 0 ]] && break; sleep 1
done
CKD=/tmp/readall-checksums
for h in "${HOSTS[@]}"; do ssh -n $h "rm -rf $CKD && mkdir -p $CKD$([[ $ARM == check-* || -n ${CHECK_FULL:-} ]] && echo " && touch $CKD/FULL")"; done
{ grep -o -- '-Dnexmark\.[a-z.]*=[0-9]*' $FLINK_HOME/conf/config.yaml | tr '\n' ' '
  python3 -c "import zipfile,glob,sys; print('jar: ' + ('deterministic' if any('nexmark-deterministic.txt' in zipfile.ZipFile(j).namelist() for j in glob.glob(sys.argv[1] + '/lib/nexmark-flink-*.jar')) else 'reference'))" $FLINK_HOME
} > $R/determinism 2>&1
date -Is > $R/started
cp $NX/tmconf $R/tmconf 2>/dev/null || echo ref > $R/tmconf; cp $FLINK_HOME/conf/config.yaml $R/flink-config.yaml
watchdog() {
  local M=${HOSTS[0]} t=0 T0=$(($(date +%s%3N)))
  while sleep 5; do
    st=$(curl -s http://$M:8081/jobs/overview | python3 -c "
import json,sys
j=[x for x in json.load(sys.stdin)['jobs'] if x['name']=='$Q' and x['start-time']>=$T0]
print(max(j,key=lambda x:x['start-time'])['state'] if j else '')" 2>/dev/null)
    if [[ $st == FINISHED || $st == FAILED || $st == CANCELED ]]; then
      t=$((t+5)); if (( t >= 30 )); then echo below-floor > $R/watchdog
        for p in $(jps -l | awk '$2=="com.github.nexmark.flink.Benchmark" || $2=="com.github.nexmark.flink.JarQueryRunnerV2" {print $1}'); do kill $p; done
        return; fi
    fi
  done
}
cpu_probe() {
  local M=${HOSTS[0]} T0=$(($(date +%s%3N))) phase=wait
  while sleep 0.2; do
    st=$(curl -s http://$M:8081/jobs/overview | python3 -c "
import json,sys
j=[x for x in json.load(sys.stdin)['jobs'] if x['name']=='$Q' and x['start-time']>=$T0]
print(max(j,key=lambda x:x['start-time'])['state'] if j else '')" 2>/dev/null)
    if [[ $phase == wait && -n $st ]]; then
      for h in "${HOSTS[@]}"; do ssh -n $h bash $NX/tm_cpu.sh; done | paste -sd' ' > $R/cpu_start; date +%s%3N > $R/cpu_start_t; phase=run
    fi
    if [[ $phase == run && ( $st == FINISHED || $st == FAILED || $st == CANCELED ) ]]; then
      for h in "${HOSTS[@]}"; do ssh -n $h bash $NX/tm_cpu.sh; done | paste -sd' ' > $R/cpu_end; date +%s%3N > $R/cpu_end_t; return
    fi
  done
}
cpu_probe & CP=$!
watchdog & WD=$!
health() {
  local M=${HOSTS[0]} T0=$(($(date +%s%3N))) lowtm=0 bad=0
  while sleep 5; do
    r=$(curl -s -m 5 http://$M:8081/overview | python3 -c "import json,sys; print(json.load(sys.stdin)['taskmanagers'])" 2>/dev/null)
    [[ -n $r && $r -lt 8 ]] && lowtm=$((lowtm + 5)) || lowtm=0
    st=$(curl -s -m 5 http://$M:8081/jobs/overview | python3 -c "
import json,sys
j=[x for x in json.load(sys.stdin)['jobs'] if x['start-time']>=$T0 and x['state'] in ('RESTARTING','FAILING')]
print(len(j))" 2>/dev/null)
    [[ -n $st && $st -gt 0 ]] && bad=$((bad + 5)) || bad=0
    if (( lowtm >= 30 || bad >= 60 )); then
      echo "aborted at $(date -Is): taskmanagers=$r (low ${lowtm}s), restarting/failing jobs=$st (${bad}s)" > $R/aborted
      for p in $(jps -l | awk '$2=="com.github.nexmark.flink.Benchmark" || $2=="com.github.nexmark.flink.JarQueryRunnerV2" {print $1}'); do kill $p; done
      return
    fi
  done
}
health & HL=$!
owned_probe() {
  local M=${HOSTS[0]} T0=$(($(date +%s%3N)))
  while sleep 2; do
    python3 - $M $Q $T0 $R <<'PY' && return
import json, sys, urllib.request, urllib.parse
M, q, t0, r = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
get = lambda p: json.load(urllib.request.urlopen('http://%s:8081%s' % (M, p), timeout=10))
j = [x for x in get('/jobs/overview')['jobs'] if x['name'] == q and x['start-time'] >= t0]
if not j:
    sys.exit(1)
j = max(j, key=lambda x: x['start-time'])
if j['state'] != 'RUNNING':
    sys.exit(0 if j['state'] in ('FINISHED', 'FAILED', 'CANCELED') else 1)
tot = {'liveBytesAtRestore': 0, 'storedBytes': 0}
for v in get('/jobs/%s' % j['jid'])['vertices']:
    if v['status'] != 'RUNNING':
        sys.exit(1)
    base = '/jobs/%s/vertices/%s/subtasks/metrics' % (j['jid'], v['id'])
    for m in get(base):
        k = m['id'].rsplit('.', 1)[-1]
        if '.ownedState.' in m['id'] and k in tot:
            tot[k] += int(float(get(base + '?agg=sum&get=' + urllib.parse.quote(m['id']))[0]['sum']))
if not open(r + '/owned_live', 'a+').tell():
    open(r + '/owned_live', 'w').write(str(tot['liveBytesAtRestore']))
open(r + '/owned_stored', 'w').write(str(tot['storedBytes']))
sys.exit(1)
PY
  done
}
[[ $ARM != stock* && $ARM != check-stock ]] && { owned_probe & OP=$!; }
if [[ -n "${PROFILE_S:-}" ]]; then
  ( T0=$(($(date +%s%3N))); while sleep 0.5; do
      st=$(curl -s http://${HOSTS[0]}:8081/jobs/overview | python3 -c "
import json,sys
j=[x for x in json.load(sys.stdin)['jobs'] if x['name']=='$Q' and x['start-time']>=$T0]
print('run' if j else '')" 2>/dev/null)
      [[ $st == run ]] && break
    done
    tm=$(jps -l | awk '$2=="org.apache.flink.runtime.taskexecutor.TaskManagerRunner" {print $1; exit}'); echo $tm > $R/profile.pid
    if [[ $PROFILE_S == job ]]; then $NX/asprof/bin/asprof start -e cpu -i 1ms $tm > $R/profile.log 2>&1; exit; fi
    $NX/asprof/bin/asprof -e cpu -i 1ms -d $PROFILE_S -o collapsed -f $R/profile.collapsed $tm > $R/profile.log 2>&1
    python3 $NX/profile_report.py $R/profile.collapsed > $R/profile.txt 2>&1 ) &
fi
if [[ $ARM == stock || $ARM == check-stock ]]; then
  (cd $NX/nexmark && timeout -k 30 ${RUN_TIMEOUT:-2400} ./bin/run_query.sh oa $Q) > $R/runner.out 2>&1
elif [[ $ARM == stock-* ]]; then
  V=${ARM#stock-}; cp $SQ/$Q.sql $R/orig.sql; cp $NX/tuned/$V/$Q.sql $SQ/$Q.sql; cp $SQ/$Q.sql $R/tuned.sql
  (cd $NX/nexmark && timeout -k 30 ${RUN_TIMEOUT:-2400} ./bin/run_query.sh oa $Q) > $R/runner.out 2>&1
  cp $R/orig.sql $SQ/$Q.sql
else
  J=$NX/agent-jars/$ARM-$Q.jar
  MAIN="exp2.candidate.$(echo ${Q^})Job"
  export FLINK_CLI_HOME=$NX/flink-cli
  export NEXMARK_HOME=$NX/nexmark NEXMARK_CONF_DIR=$NX/nexmark/conf NEXMARK_LIB_DIR=$NX/nexmark/lib \
         NEXMARK_QUERY_DIR=$NX/nexmark/queries NEXMARK_LOG_DIR=$NX/nexmark/log NEXMARK_BIN_DIR=$NX/nexmark/bin
  (cd $NX/nexmark && timeout -k 30 ${RUN_TIMEOUT:-2400} java -Dlog4j.configurationFile=file:$NX/nexmark/conf/log4j.properties \
     -cp "$NX/nexmark/lib/*:$FLINK_HOME/lib/*" com.github.nexmark.flink.JarQueryRunnerV2 $Q $J $MAIN \
     $([[ ${STATE_FULL_BASE:-0} == 1 ]] && echo --state-full-base true)) > $R/runner.out 2>&1
fi
echo $? > $R/exit
kill $WD $HL ${OP:-} 2>/dev/null
for _ in $(seq 150); do kill -0 $CP 2>/dev/null || break; sleep 0.2; done
kill $CP 2>/dev/null; wait $CP 2>/dev/null
if [[ ${PROFILE_S:-} == job && -f $R/profile.pid ]]; then
  $NX/asprof/bin/asprof stop -o collapsed -f $R/profile.collapsed $(cat $R/profile.pid) >> $R/profile.log 2>&1
  python3 $NX/profile_report.py $R/profile.collapsed > $R/profile.txt 2>&1
fi
cancel_running
date -Is > $R/ended
cp $SQ/$Q.sql $R/ 2>/dev/null
CK=$NX/ck-tmp; rm -rf $CK; mkdir -p $CK
for h in "${HOSTS[@]}"; do scp -q "$h:$CKD/*" $CK/ 2>/dev/null; ssh -n $h "rm -rf $CKD"; done
java -Xmx${CK_XMX:-12g} -cp $NX/readall-sink.jar exp2.readall.Checksums combine $CK $Q $R/checksum.json > $R/checksum.log 2>&1 \
  || echo '{"query": "'$Q'", "complete": false, "notes": ["combine failed: checksum.log"]}' > $R/checksum.json
mkdir -p $R/checksums; cp $CK/*.json $R/checksums/ 2>/dev/null; rm -rf $CK
python3 - $R <<'PY'
import re, sys, json, os
r = sys.argv[1]; t = open(r + '/runner.out', errors='replace').read()
m = re.findall(r'Summary Average: EventsNum=([\d,]+), Cores=([\d.]+), Time=([\d.]+) s, Initialize Time=([\d.]+) s', t)
import os
out = {'ok': bool(m)}
if os.path.exists(r + '/watchdog'):
    out['below_measurement_floor'] = True
if os.path.exists(r + '/aborted'):
    out['aborted'] = open(r + '/aborted').read().strip()
if m:
    ev, c, tm, it = m[-1]
    out.update(events=int(ev.replace(',', '')), cores=float(c), time_s=float(tm), recovery_s=float(it),
               cores_x_time=round(float(c) * float(tm), 1))
# cross-check: the measured job's own duration from Flink's REST API (start to end time)
import urllib.request
try:
    M = open('/home/ec2-user/nx/hosts').readline().strip()
    jobs = json.load(urllib.request.urlopen('http://%s:8081/jobs/overview' % M))['jobs']
    q = [x for x in r.rsplit('/', 1)[1].split('-') if re.fullmatch(r'q\d+', x)][0]
    t0 = int(os.path.getmtime(r + '/started') * 1000) - 5000
    m = [j for j in jobs if j['name'] == q and j['end-time'] > 0 and j['start-time'] >= t0]
    if m:
        j = max(m, key=lambda j: j['start-time'])
        out['flink_job_s'] = round((j['end-time'] - j['start-time']) / 1000, 2)
        out['flink_job_state'] = j['state']
    # state at exactly 150 M events: the warm-up's last completed checkpoint (the one restored from),
    # and the measured job's last checkpoint (state at the end)
    def last_cp(name):
        js = [x for x in jobs if x['name'] == name and x['start-time'] >= t0]
        if not js:
            return None
        jid = max(js, key=lambda x: x['start-time'])['jid']
        c = json.load(urllib.request.urlopen('http://%s:8081/jobs/%s/checkpoints' % (M, jid)))
        lc = (c.get('latest') or {}).get('completed') or {}
        return {k: lc.get(k) for k in ('state_size', 'checkpointed_size', 'end_to_end_duration')} if lc else None
    # exact measurement: TaskManager CPU seconds between the measured job's RUNNING and its end, over
    # Flink's own job duration; Cores = CPU seconds / job seconds (Nexmark's Cores is the same ratio,
    # sampled every second), Cores x Time = CPU seconds
    if os.path.exists(r + '/cpu_end') and m:
        c0 = sum(map(float, open(r + '/cpu_start').read().split()))
        c1 = sum(map(float, open(r + '/cpu_end').read().split()))
        js = (j['end-time'] - j['start-time']) / 1000
        # probe window: from first seeing the job (CREATED/RUNNING) to seeing it end, 0.2 s polling
        w = (int(open(r + '/cpu_end_t').read()) - int(open(r + '/cpu_start_t').read())) / 1000
        out['exact'] = {'cpu_s': round(c1 - c0, 1), 'job_s': round(js, 3), 'probe_window_s': round(w, 2),
                        'cores': round((c1 - c0) / js, 2) if js else None}
    # records in and out of every operator chain of the measured job (pre-shuffle reduction)
    if m:
        v = json.load(urllib.request.urlopen('http://%s:8081/jobs/%s' % (M, j['jid'])))['vertices']
        out['vertices'] = [{'name': x['name'][:120], 'parallelism': x['parallelism'],
                            'read_records': x['metrics'].get('read-records'), 'write_records': x['metrics'].get('write-records')} for x in v]
    out['state_at_warmup_end'] = last_cp(q + '_warmup')
    out['state_at_end'] = last_cp(q)
    # OwnedState's exact live state at the end of the warm-up (owned_probe; 0: agent job without OwnedState)
    if os.path.exists(r + '/owned_live') or os.path.exists(r + '/owned_stored'):
        rd = lambda f: int(open(r + '/' + f).read() or 0) if os.path.exists(r + '/' + f) else 0
        out['owned_live_bytes'] = rd('owned_live')
        if out['state_at_warmup_end'] is not None:
            out['state_at_warmup_end']['owned_live_bytes'] = out['owned_live_bytes']
        if out['state_at_end'] is not None:
            out['state_at_end']['owned_stored_bytes'] = rd('owned_stored')
except Exception as e:
    out['flink_job_error'] = repr(e)
# the output checksum (readall sink) and the generator's determinism
try:
    out['output'] = json.load(open(r + '/checksum.json'))
    out['determinism'] = open(r + '/determinism').read().strip()
except Exception as e:
    out['output_error'] = repr(e)
json.dump(out, open(r + '/summary.json', 'w')); print(json.dumps(out))
PY
mkdir -p $R/flink-logs
for h in "${HOSTS[@]}"; do scp -q "$h:$FLINK_HOME/log/*.log" $R/flink-logs/ 2>/dev/null; done
