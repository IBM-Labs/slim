#!/usr/bin/env bash
# usage: vm_lateness_setup.sh       (env CHECK_EVENTS=40000000, PREP_PARALLEL=2)
set -euo pipefail
W=/home/ec2-user/agent-vm/workspace; X=$W/bespoke-streaming; H=$X/harness/lateness; TR=/home/ec2-user/trace; DO=$TR/dropoff
export PATH=$PATH:/usr/local/bin
mkdir -p $TR $DO/refs; cd $TR
avail=$(df -BG --output=avail $TR | tail -1 | tr -dc 0-9); (( avail >= 220 )) || { echo "only ${avail} GB free on $TR; need 220 (bench-vm up --disk 300)"; exit 1; }
[[ -e ~/.config/agent-vm/model.env ]] || { echo "no model settings: run bench-vm relay GROUP first (lateness_vms.sh relay)"; exit 1; }
python3 -c "import pyarrow, numpy" 2>/dev/null || { python3 -m pip --version > /dev/null 2>&1 || sudo dnf install -y -q python3-pip; python3 -m pip install -q --user pyarrow numpy; }
for m in 01 02 03 04 05 06 07 08 09; do
  f=yellow_tripdata_2015-$m.parquet
  if [[ ! -s $f ]]; then
    curl -sSf --retry 5 -o $f.part https://d37ci6vzurychx.cloudfront.net/trip-data/$f || { echo "download of $f failed"; exit 1; }
    mv -f $f.part $f
  fi
done
n=$(python3 -c "import pyarrow.parquet as pq; print(sum(pq.ParquetFile(f'yellow_tripdata_2015-{m:02d}.parquet').metadata.num_rows for m in range(1, 10)))")
[[ $n == 110973662 ]] && echo "TLC 2015-01..09: $n trips" || { echo "TLC 2015-01..09: $n trips, expected 110973662"; exit 1; }
P=${PREP_PARALLEL:-2}
nice bash $X/harness/trace/prepare_data.sh $TR $P > $TR/prepare-event.log 2>&1 &
pe=$!; sleep 60
CHECK_EVENTS=${CHECK_EVENTS:-40000000} nice bash $H/prepare_dropoff_order.sh $TR $P > $TR/prepare-dropoff.log 2>&1 &
pd=$!
wait $pe || { tail -5 $TR/prepare-event.log; exit 1; }; wait $pd || { tail -5 $TR/prepare-dropoff.log; exit 1; }
tail -1 $TR/prepare-event.log; tail -1 $TR/prepare-dropoff.log
( python3 $H/validate_dropoff.py $DO --event $TR > $DO/validate.json 2> $DO/validate.err; echo "validate_dropoff rc $?" >> $DO/validate.err
  python3 $H/disorder_profile.py $DO/replay.jsonl $DO/disorder.json > $DO/disorder.log 2>&1
  python3 $H/disorder_profile.py $DO/replay.jsonl $DO/disorder-t5.json --bucket-s 3600 > $DO/disorder-t5.log 2>&1
  python3 $H/disorder_profile.py $DO/replay.jsonl $DO/disorder-t6.json --bucket-s 60 > $DO/disorder-t6.log 2>&1 ) &
pv=$!
mkdir -p $TR/refs-py
for q in t1 t2 t3 t4 t5 t6; do python3 $X/harness/trace/structured/tests/py_reference_trace.py $q $TR/gate.jsonl $TR/refs-py/ref-$q-gate.json $TR/refs-py/rows-$q-gate.jsonl; done
bash $X/harness/trace/vm_trace_agent_setup.sh
source $X/harness/runner/vm/env.sh; source $X/harness/trace/vm/trace-env.sh; K=$BS_KAFKA_HOME/bin; F=$X/harness/trace/structured
mk() {
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $1 > /dev/null 2>&1 || true; sleep 3
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $1 --partitions $2 --replication-factor 1 > /dev/null
  for i in $(seq 30); do [[ $($K/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $1 2>/dev/null | grep -c 'Leader: 1') == $2 ]] && break; sleep 1; done; sleep 5
  java -cp "$F/lib:$X/harness/oracle/target/harness.jar" Produce $3 $1 > /dev/null
  local want=$(wc -l < $3) got=$($K/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $1 | awk -F: '{s += $3} END {print s}')
  [[ $want == $got ]] && echo "$1: $got records in $2 partitions" || { echo "$1: $got records, expected $want"; exit 1; }
}
mk trace-check-do 4 $DO/check.jsonl
mk trace-bench-do 4 $DO/replay.jsonl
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
wait $pv || true
tail -2 $DO/validate.err; python3 -c "import json; d=json.load(open('$DO/validate.json')); print('validate_dropoff failed:', d['failed'])"
mkdir -p $X/results/lateness; cp $DO/validate.json $DO/disorder.json $DO/disorder-t5.json $DO/disorder-t6.json $DO/SHA256SUMS $DO/lines.txt $X/results/lateness/ 2>/dev/null || true
ln -sf ~/.config/agent-vm/model.env ~/.exp2-agent-env
bash $X/harness/invab/vm/invab_vm_modelcheck.sh
echo LATENESS-READY
