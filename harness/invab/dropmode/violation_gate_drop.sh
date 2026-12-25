#!/usr/bin/env bash
# usage: violation_gate_drop.sh QUERY JAR WORK OUT   (DEV = the base stream)
set -uo pipefail
q=$1; JAR=$2; W=$3; OUT=$4
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; S=$X/harness/structured; D=$(cd "$(dirname "$0")" && pwd)
DEV=${DEV:-$W/data/dev.jsonl}; mkdir -p $OUT/streams
NORM=${DEV%.jsonl}.norm.jsonl
[[ -s $NORM ]] || { python3 -c "
import json, sys
with open(sys.argv[2], 'w') as o:
    for l in open(sys.argv[1]):
        p, j = l.split('\t', 1); o.write(p + '\t' + json.dumps(json.loads(j), separators=(',', ':')) + '\n')
" $DEV $NORM.tmp && mv $NORM.tmp $NORM; }
(cd $S && PYTHONHASHSEED=0 python3 -m lib.violations $W/stage2/invariants.json $DEV $OUT/streams $W $q) > $OUT/streams.json
: > $OUT/violations.txt
WINDOWED=" q5 q7 q8 q11 t2 "
for f in $OUT/streams/*.jsonl; do
  [[ -f $f ]] || continue; n=$(basename $f .jsonl); inv=${n%%--*}; T=orch-$q-$n-$$
  latalt=""
  if [[ $WINDOWED == *" $q "* ]]; then
    lt=$(cd $S && python3 -m lib.lateness $f $OUT/$n-dropped.jsonl)
    if [[ $lt != *'"late": 0'* ]]; then
      if [[ $lt != *'"ambiguous": 0'* ]]; then echo "$n: skipped ($lt: outcome depends on window geometry)" >> $OUT/violations.txt; rm -f $f $OUT/$n-dropped.jsonl; continue; fi
      python3 $S/checks/make_ref.py $W $q $OUT/$n-dropped.jsonl $OUT/$n-ref-dropped.json > /dev/null; latalt=$OUT/$n-ref-dropped.json
    fi
    rm -f $OUT/$n-dropped.jsonl
  fi
  python3 $S/checks/make_ref.py $W $q $f $OUT/$n-ref.json > /dev/null
  wo=""
  if inj=$(python3 $D/dropstream.py $f $NORM $OUT/$n-without.jsonl 2>/dev/null); then
    python3 $S/checks/make_ref.py $W $q $OUT/$n-without.jsonl $OUT/$n-ref-without.json > /dev/null; wo=$OUT/$n-ref-without.json
    echo "$inj" > $OUT/$n-injected.jsonl
  fi
  rm -f $OUT/$n-without.jsonl
  alt=(); [[ -n $latalt ]] && alt=(--ref-alt $latalt) || { [[ -n $wo ]] && alt=(--ref-alt $wo); }
  REFO=$OUT/$n-ref.json
  if [[ $n == *--conflict-* && -n $wo ]]; then
    if python3 - $f $OUT/$n-injected.jsonl $OUT/$n-without-orig.jsonl <<'PY'
import json, sys
f, inj, out = sys.argv[1:4]
irec = json.loads(open(inj).read().split('\t', 1)[-1])
ent = next(k for k in ('auction', 'person', 'bid') if irec.get(k))
key = irec[ent].get('id')
lines = open(f).read().splitlines(True); done = False
with open(out, 'w') as o:
    for l in lines:
        r = json.loads(l.split('\t', 1)[-1])
        if not done and key is not None and (r.get(ent) or {}).get('id') == key and r != irec:
            done = True; continue
        o.write(l)
sys.exit(0 if done else 1)
PY
    then python3 $S/checks/make_ref.py $W $q $OUT/$n-without-orig.jsonl $OUT/$n-ref-without-orig.json > /dev/null && REFO=$OUT/$n-ref-without-orig.json; fi
    rm -f $OUT/$n-without-orig.jsonl
  fi
  $X/../opt/kafka_2.13-4.4.0/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $T --partitions 4 --replication-factor 1 >/dev/null
  java -cp "$S/lib:$X/harness/oracle/target/harness.jar" Produce $f $T > /dev/null
  (cd $X/harness/runner && source vm/env.sh && timeout ${GATE_TIMEOUT:-3600} ./run.py gate $q $JAR --quick --topic $T --ref $REFO "${alt[@]}" --label orch-drop) > $OUT/$n.log 2>&1
  g=$(grep -o 'GATE [A-Z]*' $OUT/$n.log | tail -1); d=$(grep -o '"run_dir": "[^"]*"' $OUT/$n.log | tail -1 | cut -d'"' -f4)
  viaalt=0; [[ -n "$d" ]] && grep -q 'matches the alternative answer' $d/result.json 2>/dev/null && viaalt=1
  [[ $REFO != $OUT/$n-ref.json && $(grep -o 'GATE [A-Z]*' $OUT/$n.log | tail -1) == 'GATE PASS' ]] && viaalt=1
  same=0; [[ ${#alt[@]} -gt 0 ]] && cmp -s $OUT/$n-ref.json $OUT/$n-ref-without.json && same=1
  drops=0; stops=0; msgs=""
  if [[ -n "$d" ]]; then
    drops=$(grep -rh 'GUARD-DROP' $d/flink-logs 2>/dev/null | wc -l)
    msgs=$(grep -rh 'GUARD-DROP' $d/flink-logs 2>/dev/null | sed 's/.*GUARD-DROP //' | sort | uniq -c | head -3 | tr '\n' ';')
    stops=$(grep -rh 'IllegalStateException: guard: ' $d/flink-logs 2>/dev/null | wc -l)
  fi
  viol=$(python3 -c "import json, sys
n = sys.argv[2]; own = n.split('--')[0]
try: e = [x for x in json.load(open(sys.argv[1])) if x.get('file', '').endswith('/' + n + '.jsonl')]
except Exception: e = []
print(' '.join(dict.fromkeys([own] + ((e[0].get('violates') or []) if e else []))))" $OUT/streams.json $n)
  pat=(); for vi in $viol; do pat+=(-e "guard: $vi"); done
  ok=$(grep -rh 'GUARD-DROP' $d/flink-logs 2>/dev/null | grep -c "${pat[@]}" || true); [[ $inv == window_late ]] && ok=$drops
  how=first
  if [[ $g != "GATE PASS" && $drops -gt 0 && -n $latalt && -n $wo ]]; then
    (cd $X/harness/runner && source vm/env.sh && timeout ${GATE_TIMEOUT:-3600} ./run.py gate $q $JAR --quick --topic $T --ref $wo --label orch-drop2) > $OUT/$n-2.log 2>&1
    g=$(grep -o 'GATE [A-Z]*' $OUT/$n-2.log | tail -1); d=$(grep -o '"run_dir": "[^"]*"' $OUT/$n-2.log | tail -1 | cut -d'"' -f4)
    drops=$(grep -rh 'GUARD-DROP' $d/flink-logs 2>/dev/null | wc -l); viaalt=1; how=second
  fi
  if [[ $g != "GATE PASS" ]]; then [[ -z $g || $g == "GATE ERROR" ]] && v=error || v=WRONG
  elif [[ $drops -eq 0 ]]; then [[ $viaalt == 1 ]] && v=exact-dropped-unreported || v=exact-kept
  elif [[ $viaalt == 1 || $same == 1 ]]; then [[ $ok -ge 1 ]] && v=exact-dropped || v=exact-dropped-other-guard
  else v=false-alarm; fi
  echo "$n: $g; run: $how; alt: $([[ -n $latalt ]] && echo windows-late || echo without-record); alt-match: $viaalt; answers-equal: $same; drops: $drops ($msgs); stops: $stops; verdict: $v" >> $OUT/violations.txt
  $X/../opt/kafka_2.13-4.4.0/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $T >/dev/null 2>&1
  rm -f $f
done
grep -q -E 'WRONG|false-alarm' $OUT/violations.txt && exit 1 || exit 0
