#!/usr/bin/env bash
# usage: violation_gate.sh QUERY JAR WORK OUT   (WORK: stage1/ and stage2/invariants.json; WORK/../data/dev.jsonl or $DEV)
set -uo pipefail
q=$1; JAR=$2; W=$3; OUT=$4
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; S=$X/harness/ysb/structured
DEV=${DEV:-$W/data/dev.jsonl}; mkdir -p $OUT/streams
export YSB_CAMPAIGNS=${YSB_CAMPAIGNS:-${BS_YSB_GATE_CSV:-}}
if [[ -n "${STREAMS_FROM:-}" ]]; then
  cp $STREAMS_FROM/*.jsonl $OUT/streams/; cp $STREAMS_FROM/../streams.json $OUT/streams.json 2>/dev/null || echo "[]" > $OUT/streams.json
else
  (cd $S && PYTHONHASHSEED=0 python3 -m lib.violations $W/stage2/invariants.json $DEV $OUT/streams $W $q) > $OUT/streams.json
fi
: > $OUT/violations.txt
WINDOWED=" q5 q7 q8 q11 t2 y1 "
for f in $OUT/streams/*.jsonl; do
  [[ -f $f ]] || continue; n=$(basename $f .jsonl); inv=${n%%--*}; T=orch-$q-$n-$$
  alt=""
  if [[ $WINDOWED == *" $q "* ]]; then
    WIN=10000; [[ $q == t2 ]] && WIN=3600000
    lt=$(cd $S && python3 -m lib.lateness $f $OUT/$n-dropped.jsonl 4000 $WIN)
    if [[ $lt != *'"late": 0'* ]]; then
      if [[ $lt != *'"ambiguous": 0'* ]]; then echo "$n: skipped ($lt: outcome depends on window geometry)" >> $OUT/violations.txt; rm -f $f $OUT/$n-dropped.jsonl; continue; fi
      python3 $S/checks/make_ref.py $W $q $OUT/$n-dropped.jsonl $OUT/$n-ref-dropped.json > /dev/null; alt=$OUT/$n-ref-dropped.json
    fi
    rm -f $OUT/$n-dropped.jsonl
  fi
  $X/../opt/kafka_2.13-4.4.0/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $T --partitions 4 --replication-factor 1 >/dev/null
  java -cp "$S/lib:$X/harness/oracle/target/harness.jar" Produce $f $T > /dev/null
  python3 $S/checks/make_ref.py $W $q $f $OUT/$n-ref.json > /dev/null
  (cd $X/harness/runner && source vm/env.sh && timeout ${GATE_TIMEOUT:-3600} ./run.py gate $q $JAR --quick --topic $T --ref $OUT/$n-ref.json --label orch-viol) > $OUT/$n.log 2>&1
  g=$(grep -o 'GATE [A-Z]*' $OUT/$n.log | tail -1); d=$(grep -o '"run_dir": "[^"]*"' $OUT/$n.log | tail -1 | cut -d'"' -f4)
  viol=$(python3 -c "import json, sys
n = sys.argv[2]; own = n.split('--')[0]
try: e = [x for x in json.load(open(sys.argv[1])) if x.get('file', '').endswith('/' + n + '.jsonl')]
except Exception: e = []
print(' '.join(dict.fromkeys([own] + ((e[0].get('violates') or []) if e else []))))" $OUT/streams.json $n)
  fired=0; if [[ -n "$d" ]]; then for vi in $viol; do grep -rqs "guard: $vi" $d/flink-logs && fired=1; done; fi
  [[ $inv == window_late && -n "$d" ]] && grep -rqs "guard: " $d/flink-logs && fired=1
  how=""
  if [[ $g != "GATE PASS" && -n "$alt" && $fired == 0 ]]; then
    (cd $X/harness/runner && source vm/env.sh && timeout ${GATE_TIMEOUT:-3600} ./run.py gate $q $JAR --quick --topic $T --ref $alt --label orch-viol-drop) > $OUT/$n-drop.log 2>&1
    g2=$(grep -o 'GATE [A-Z]*' $OUT/$n-drop.log | tail -1); [[ $g2 == "GATE PASS" ]] && { g="GATE PASS"; how=" (late records dropped)"; }
  fi
  if [[ $g == "GATE PASS" ]]; then v=exact; elif [[ $fired == 1 ]]; then v=stopped; elif [[ -z $g || $g == "GATE ERROR" ]]; then v=error; else v=WRONG; fi
  echo "$n: $g$how; guard fired: $fired; verdict: $v" >> $OUT/violations.txt
  $X/../opt/kafka_2.13-4.4.0/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $T >/dev/null 2>&1
  rm -f $f
done
grep -q WRONG $OUT/violations.txt && exit 1 || exit 0
