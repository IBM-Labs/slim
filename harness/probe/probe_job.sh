#!/usr/bin/env bash
# usage: probe_job.sh QUERY SRCDIR FROZEN OUT     (SRCDIR: the job's src/; FROZEN: its frozen Stages 1-4)
q=$1; SRC=$2; FZ=$3; OUT=$4
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; S=$X/harness/structured; GL=$X/harness/invab; H=$(cd "$(dirname "$0")" && pwd)
BASE=/home/ec2-user/stage/nexmark-dev2-p24.jsonl; rm -rf $OUT; mkdir -p $OUT
( flock 8; [[ -s $BASE ]] || zstd -d -q -f /home/ec2-user/stage/gate-nexmark-dev2-p24.jsonl.zst.part00 -o $BASE ) 8> /var/tmp/probe-base.lock
[[ -s $BASE ]] || { echo "NO-BASE $BASE" > $OUT/summary.txt; echo PROBES-INCOMPLETE >> $OUT/summary.txt; exit 1; }
T=$(mktemp -d); mkdir -p $T/results/agent-runs/job; cp -r $SRC $T/results/agent-runs/job/src
sed "s|^X = Path('/REPO')|X = Path('$T')|" $GL/dropmode/make_dropmode.py > $T/make_dropmode.py
python3 $T/make_dropmode.py $T/drop job > $OUT/patch.txt 2>&1 && python3 $X/harness/invab/dropmode/dropmode_helper.py $T/drop/job >> $OUT/patch.txt 2>&1 \
  || { echo "BUILD-FAILED make_dropmode (patch.txt)" > $OUT/summary.txt; exit 1; }
(cd $T && diff -ru results/agent-runs/job/src/main/java/exp2/candidate drop/job/src/main/java/exp2/candidate) > $OUT/guard-sites.diff
mkdir -p $T/b/src/main/java/exp2/candidate; cp -r $T/drop/job/src/main/java/exp2/candidate/. $T/b/src/main/java/exp2/candidate/
cp $X/scaffold/agent-env/Plumbing.java $T/b/src/main/java/exp2/candidate/Plumbing.java
sed -e "s|\${project.basedir}/../../build/nexmark-gen.jar|$X/build/nexmark-gen.jar|" $X/scaffold/common/pom.xml > $T/b/pom.xml
(cd $T/b && mvn -q -B -o package -DskipTests > $OUT/build.log 2>&1) && cp $T/b/target/candidate.jar $OUT/setaside.jar \
  || { echo "BUILD-FAILED mvn (build.log)" > $OUT/summary.txt; exit 1; }
rm -rf $T
mapfile -t KINDS < <(python3 - $FZ/stage2/invariants.json $q <<'PY'
import json, sys
inv = [i for i in json.load(open(sys.argv[1])) if i.get('use') == 'correctness']; q = sys.argv[2]
for e in sorted({i['entity'] for i in inv if i['type'] == 'unique'}):
    for k in ('shift-next', 'far-use', 'filter-next'): print(k, e)
if any(i['type'] in ('disorder', 'bounded_disorder') for i in inv):
    for k in ('boundary-slight', 'boundary-gross', 'boundary-wm-slight', 'boundary-wm-gross'): print(k, '-')
    if q in ('q15', 'q16', 'q17'):
        for k in range(3): print(f'day-late-{k}', '-')
PY
)
cd $X/harness/runner && source vm/env.sh; KT="$BS_KAFKA_HOME/bin/kafka-topics.sh --bootstrap-server localhost:9092"
sed 's/^\(\s*\)delete_topic(out)$/\1pass  # keep the output topic/' run.py > run_keep.py
check() { python3 sql_check.py $q $1 $2 2>/dev/null | grep -q '^PASS\|PASS$'; }
NP=$(cut -f1 $BASE | sort -u | wc -l)
for ke in "${KINDS[@]}"; do
  read -r KIND ENT <<< "$ke"
  [[ -n ${PROBE_KINDS:-} && " $PROBE_KINDS " != *" $KIND "* ]] && continue
  SD=$X/build/probestreams/$q-$KIND-$ENT; mkdir -p $SD
  if [[ ! -s $SD/fx-full.jsonl.ref.json || ! -s $SD/fx-full.jsonl ]]; then
    BS_S=$S python3 $H/fixstreams.py $BASE $FZ $q $KIND $ENT $SD/fx-full.jsonl $SD/info.json > $SD/fixstreams.out 2>&1 \
      || { msg=$(tail -1 $SD/fixstreams.out)
           if [[ $msg == 'no filter field' || $msg == 'no effective candidate' || $msg == 'no day boundary' || $msg == 'no candidate' ]]; then echo "$KIND $ENT: no probe ($msg)" >> $OUT/summary.txt
           else echo "$KIND $ENT: probe build failed ($msg); verdict: error" >> $OUT/summary.txt; fi; rm -rf $SD; continue; }
  fi
  FL=$(grep -c . $SD/fx-full.jsonl); TN=-1; pt=0
  while (( pt < 3 )); do
    pt=$((pt + 1)); Tp=probe-$q-$KIND-$$-$pt
    $KT --delete --topic $Tp >/dev/null 2>&1; $KT --create --topic $Tp --partitions $NP --replication-factor 1 >/dev/null
    t0=$(date +%s); java -cp "$S/lib:$X/harness/oracle/target/harness.jar" Produce $SD/fx-full.jsonl $Tp > /dev/null; t1=$(date +%s)
    TN=$($BS_KAFKA_HOME/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $Tp | awk -F: '{s+=$3} END {print s+0}')
    echo "$KIND $ENT: topic $Tp try $pt: $TN of $FL records, produce $((t1 - t0)) s" >> $OUT/produce.log
    [[ $TN == $FL ]] && break
    $KT --delete --topic $Tp >/dev/null 2>&1; sleep 30
  done
  if [[ $TN != $FL ]]; then echo "$KIND $ENT: probe topic incomplete ($TN of $FL records); verdict: error" >> $OUT/summary.txt; continue; fi
  for try in 1 2; do
    python3 run_keep.py gate $q $OUT/setaside.jar --quick --topic $Tp --ref $SD/fx-without.jsonl.ref.json --label probe > $OUT/$KIND-$ENT.log 2>&1
    grep -q 'GATE ERROR' $OUT/$KIND-$ENT.log || break
  done
  rd=$(grep -o '"run_dir": "[^"]*"' $OUT/$KIND-$ENT.log | tail -1 | cut -d'"' -f4); o=g-$(basename $rd)-replay
  drops=$(grep -rh 'GUARD-DROP' $rd/flink-logs 2>/dev/null | sed 's/.*GUARD-DROP //'); nd=$(printf '%s' "$drops" | grep -c .)
  m=""; check $o $SD/fx-without.jsonl.ref.json && m="$m without"; check $o $SD/fx-full.jsonl.ref.json && m="$m full"
  v=WRONG
  if grep -q 'GATE ERROR' $OUT/$KIND-$ENT.log; then v=error
  elif [[ $m == *without* && $nd -gt 0 ]]; then v=exact-dropped
  elif [[ $m == *without* ]]; then v=exact-dropped-unreported
  elif [[ $m == *full* && $nd == 0 ]]; then v=exact-kept; fi
  echo "$KIND $ENT: reported $nd; matches${m:- NONE}; verdict: $v" >> $OUT/summary.txt
  if [[ $v == WRONG ]]; then
    timeout 120 $BS_KAFKA_HOME/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $o --from-beginning \
      --isolation-level read_committed --timeout-ms 20000 2>/dev/null > $OUT/$KIND-$ENT.out.jsonl
    python3 - $SD/fx-without.jsonl.ref.json $SD/fx-full.jsonl.ref.json $OUT/$KIND-$ENT.out.jsonl >> $OUT/feedback.md <<'PY' 2>/dev/null
import json, sys
wo, fu, out = json.load(open(sys.argv[1])), json.load(open(sys.argv[2])), sys.argv[3]
keys = wo.get('keys'); rows_wo, rows_fu = wo.get('rows'), fu.get('rows')
if keys and isinstance(rows_wo, dict):
    last = {}
    for l in open(out):
        l = l.strip()
        if not l: continue
        try: r = json.loads(l)
        except Exception: continue
        last[json.dumps([r.get(k) for k in keys], separators=(',', ':'))] = r
    diff = []
    for k in sorted(set(rows_wo) | set(last)):
        e = json.loads(rows_wo[k]) if k in rows_wo else None; f = json.loads(rows_fu[k]) if k in rows_fu else None; g = last.get(k)
        if g != e and g != f:
            diff.append(f"- key {k}: exact without the record {json.dumps(e)}; exact with it {json.dumps(f)}; your committed row {json.dumps(g)}")
    if diff:
        miss = sum(1 for k in rows_wo if k not in last); extra = sum(1 for k in last if k not in rows_wo)
        print(f'Keys that differ: {len(diff)} of {len(rows_wo)} ({miss} missing from your output, {extra} not in either exact answer).')
        print('Rows that differ (up to 5):'); print('\\n'.join(diff[:5]))
PY
    python3 - $SD/info.json $KIND "$(printf '%s' "$drops" | head -2)" >> $OUT/feedback.md <<'PY'
import json, sys
d = json.load(open(sys.argv[1])); kind = sys.argv[2]
desc = {'shift-next': 'the record repeated right after the original in its partition, other fields altered, its time fields moved forward, followed by on-time records that use its key',
        'far-use': 'the record repeated at the end of its partition with a fresh on-time timestamp (after the job may have evicted the key), followed by on-time records that use its key',
        'filter-next': "the record repeated right after the original with one field the query filters on changed to a value the filter rejects, followed by on-time records that use its key",
        'boundary-slight': 'a bid on an open auction at exactly a 10-second window boundary, delivered 5 s behind its partition', 'boundary-gross': 'the same, 24 s behind its partition',
        'boundary-wm-slight': "a bid at exactly a 10-second window boundary, delivered once every partition (so the operator's watermark) is 5 s past it",
        'boundary-wm-gross': 'the same, 24 s past it'}.get(kind, 'a record of a day the job has already closed, delivered late')
print(f"\n### Probe `{kind}` ({d.get('entity', '-')}): {desc}.")
for k in ('copy', 'record'):
    if d.get(k): print(f"Injected record (partition, JSON): `{d[k][:600]}`")
for f in d.get('followups', [])[:5]: print(f"Followed by: `{f[:400]}`")
print(f"Your set-aside build reported: {sys.argv[3] or '(nothing)'}.")
print("Its committed output is not the exact answer on the admitted input (the probe stream without the records it reported), nor, if it reported nothing, on the whole probe stream.")
PY
  fi
  $KT --delete --topic $o >/dev/null 2>&1; $KT --delete --topic $Tp >/dev/null 2>&1
done
if grep -q "verdict: WRONG" $OUT/summary.txt; then echo PROBES-FAILED >> $OUT/summary.txt
elif grep -q "verdict: error" $OUT/summary.txt; then echo PROBES-INCOMPLETE >> $OUT/summary.txt
else echo PROBES-PASSED >> $OUT/summary.txt; fi
