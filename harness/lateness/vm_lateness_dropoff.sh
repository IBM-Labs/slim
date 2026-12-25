#!/usr/bin/env bash
# usage: vm_lateness_dropoff.sh      (env CHECK_EVENTS=40000000, PREP_PARALLEL=2)
set -euo pipefail
W=/home/ec2-user/agent-vm/workspace; X=$W/bespoke-streaming; H=$X/harness/lateness; TR=/home/ec2-user/trace; DO=$TR/dropoff
source $X/harness/runner/vm/env.sh; source $X/harness/trace/vm/trace-env.sh; K=$BS_KAFKA_HOME/bin; F=$X/harness/trace/structured
rm -f $DO/m*.sorted $DO/m*.count
CHECK_EVENTS=${CHECK_EVENTS:-40000000} bash $H/prepare_dropoff_order.sh $TR ${PREP_PARALLEL:-2} | tail -2
mk() {
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $1 > /dev/null 2>&1 || true; sleep 3
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $1 --partitions $2 --replication-factor 1 > /dev/null
  for i in $(seq 30); do [[ $($K/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $1 2>/dev/null | grep -c 'Leader: 1') == $2 ]] && break; sleep 1; done; sleep 5
  java -cp "$F/lib:$X/harness/oracle/target/harness.jar" Produce $3 $1 > /dev/null
  local want=$(wc -l < $3) got=$($K/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $1 | awk -F: '{s += $3} END {print s}')
  [[ $want == $got ]] && echo "$1: $got records in $2 partitions" || { echo "$1: $got records, expected $want"; exit 1; }
}
mk trace-check-do 4 $DO/check.jsonl
mkdir -p $DO/refs
for q in t4 t5 t6; do
python3 $F/tests/py_reference_trace.py $q $DO/check.jsonl $DO/refs/ref-$q-check-full.json
(cd $X/harness/runner && python3 sql_reference.py $q trace-check-do $DO/refs/ref-$q-check-flink.json 2>&1 | tail -1)
python3 - $DO/refs $q <<'PY'
import json, sys
q = sys.argv[2]
a = json.load(open(f"{sys.argv[1]}/ref-{q}-check-flink.json")); b = json.load(open(f"{sys.argv[1]}/ref-{q}-check-full.json"))
same = a["rows"] == b["rows"]
print(f"{q} on trace-check-do: Flink batch and pure Python {'AGREE' if same else 'DIFFER'} ({len(b['rows'])} groups)")
sys.exit(0 if same else 1)
PY
done
echo "CHECK-READY $(date -u +%H:%M)"
( python3 $H/validate_dropoff.py $DO --event $TR > $DO/validate.json 2> $DO/validate.err; echo "validate_dropoff rc $?" >> $DO/validate.err
  python3 $H/disorder_profile.py $DO/replay.jsonl $DO/disorder.json > $DO/disorder.log 2>&1
  python3 $H/disorder_profile.py $DO/replay.jsonl $DO/disorder-t5.json --bucket-s 3600 > $DO/disorder-t5.log 2>&1
  python3 $H/disorder_profile.py $DO/replay.jsonl $DO/disorder-t6.json --bucket-s 60 > $DO/disorder-t6.log 2>&1
  mkdir -p $X/results/lateness; cp $DO/validate.json $DO/disorder.json $DO/disorder-t5.json $DO/disorder-t6.json $DO/SHA256SUMS $DO/lines.txt $X/results/lateness/ ) &
mk trace-bench-do 4 $DO/replay.jsonl
wait
tail -1 $DO/validate.err
echo "DROPOFF-READY $(date -u +%H:%M)"
