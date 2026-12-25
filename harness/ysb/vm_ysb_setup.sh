#!/usr/bin/env bash
# usage: vm_ysb_setup.sh       (env: JOBS generator processes, default 8; PLAIN_GATE=1; BASELINES=measure|skip)
set -euo pipefail
W=/home/ec2-user/agent-vm/workspace; X=$W/bespoke-streaming; Y=$X/harness/ysb; YD=/home/ec2-user/ysb; F=$Y/structured
J=${JOBS:-8}; mkdir -p $YD $X/results/ysb $X/build/refs $X/build/structured-runs; P=$X/results/ysb/setup.txt
say() { echo "$*" | tee -a $P; }
avail=$(df -BG --output=avail $W | tail -1 | tr -dc 0-9); (( avail >= 120 )) || { say "only ${avail} GB free on $W; need 120"; exit 1; }
python3 -c "import numpy" 2> /dev/null || sudo dnf install -y -q python3-numpy > /dev/null 2>&1 || true
if ! cmp -s <(sort $Y/SHA256SUMS) <(sort $YD/SHA256SUMS 2>/dev/null); then bash $Y/prepare_data.sh $YD $J > /dev/null; fi
cmp -s <(sort $Y/SHA256SUMS) <(sort $YD/SHA256SUMS) && say "event files: identical to harness/ysb/SHA256SUMS" || { say "event files DIFFER from harness/ysb/SHA256SUMS"; exit 1; }
cmp -s $YD/campaigns-dev.csv $F/lib/campaigns.csv || { say "structured/lib/campaigns.csv is not table A"; exit 1; }
bash $Y/vm_ysb_postgres.sh $YD/campaigns-dev.sql $YD/campaigns-dev.csv $YD/campaigns-gate.sql $YD/campaigns-gate.csv | tee -a $P
bash $Y/fetch_jars.sh ~/stage/ysb-jars > /dev/null
grep -v '^#' $Y/jars.txt | while read sum f p; do cp ~/stage/ysb-jars/$f $W/opt/flink-2.3.0/lib/; done
say "flink lib: $(grep -vc '^#' $Y/jars.txt) jars added ($(grep -v '^#' $Y/jars.txt | awk '{print $2}' | tr '\n' ' '))"
bash $X/harness/runner/vm/install.sh; bash $Y/vm/install_ysb.sh
for d in $X/harness/structured/lib $F/lib; do (cd $d && javac -cp $X/harness/oracle/target/harness.jar Produce.java); done
set +u; source $X/harness/runner/vm/env.sh; source $Y/vm/ysb-env.sh; set -u; K=$BS_KAFKA_HOME/bin
newtopic() {
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $1 > /dev/null 2>&1 || true; sleep 3
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $1 --partitions $2 --replication-factor 1 > /dev/null
  for i in $(seq 30); do [[ $($K/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $1 2>/dev/null | grep -c 'Leader: 1') == $2 ]] && break; sleep 1; done; sleep 5
}
count() { $K/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $1 | awk -F: '{s += $3} END {print s}'; }
PRODUCE="java -cp $F/lib:$X/harness/oracle/target/harness.jar Produce"
if [[ $(count ysb-dev-p24 2>/dev/null) != 5000000 ]]; then newtopic ysb-dev-p24 24; $PRODUCE $YD/gate-p24.jsonl ysb-dev-p24 > /dev/null; fi
say "ysb-dev-p24: $(count ysb-dev-p24) records in 24 partitions"
NB=$(cat $YD/bench.count)
if [[ $(count ysb-bench 2>/dev/null) != $NB || ! -s $YD/bench.sha256 ]]; then
  newtopic ysb-bench 4; rm -f $YD/bench.fifo; mkfifo $YD/bench.fifo
  sha256sum < $YD/bench.fifo | cut -c1-64 > $YD/bench.sha256 &
  python3 $Y/ysbgen.py stream 0 $NB 4 $J --table B | tee $YD/bench.fifo | $PRODUCE /dev/stdin ysb-bench > $YD/bench-produce.log
  wait; rm -f $YD/bench.fifo
fi
[[ $(count ysb-bench) == $NB && $(cat $YD/bench.sha256) == $(cut -c1-64 $Y/BENCH_SHA256) ]] \
  && say "ysb-bench: $NB records in 4 partitions, stream checksum = harness/ysb/BENCH_SHA256" || { say "ysb-bench: $(count ysb-bench) records, checksum $(cat $YD/bench.sha256)"; exit 1; }
mkdir -p $W/data/streams && cp $YD/gate-p24.jsonl $W/data/streams/ysb-dev-p24.jsonl
mkdir -p $YD/refs-py
for q in y0 y1; do python3 $Y/tests/py_reference_ysb.py $q $YD/gate-p24.jsonl $YD/campaigns-gate.csv $YD/refs-py/ref-$q-gate.json > /dev/null; done
cd $X/harness/runner
for q in y0 y1; do python3 sql_reference.py $q ysb-dev-p24 $X/build/refs/ref-$q-ysb-dev-p24.json 2>&1 | tail -1 >> $P; done
python3 - $X/build/refs $YD/refs-py <<'PY' | tee -a $P
import json, sys
for q in ("y0", "y1"):
    a = json.load(open(f"{sys.argv[1]}/ref-{q}-ysb-dev-p24.json")); b = json.load(open(f"{sys.argv[2]}/ref-{q}-gate.json"))
    same = a["rows"] == b["rows"] and a.get("hash") == b.get("hash")
    print(f"{q}: Flink batch and pure Python {'AGREE' if same else 'DIFFER'} ({a['rows']} rows)")
    if not same: sys.exit(1)
PY
flock /var/tmp/exp2-run.lock timeout 1800 ./run.py gate y1 stock --quick --label ysb-stock-check > $YD/stock-gate.log 2>&1 || true
say "stock y1 on the gate: $(grep -o 'GATE [A-Z]*' $YD/stock-gate.log | tail -1)"
S=$Y/scaffold; GEN=/opt/exp2/lib/nexmark-gen.jar
build() {
  local d=$1; shift; rm -rf $d; mkdir -p $d/src/main/java/exp2/candidate
  sed "s|\${project.basedir}/../../build/nexmark-gen.jar|$GEN|" $S/common/pom.xml > $d/pom.xml
  cp $S/agent-env/Plumbing.java $S/common/src/main/java/exp2/candidate/Rows.java $X/scaffold/common/src/main/java/exp2/candidate/OwnedState.java "$@" $d/src/main/java/exp2/candidate/
  (cd $d && mvn -q -B -o package > build.log 2>&1) || { tail -20 $d/build.log; exit 1; }
}
if [[ ${PLAIN_GATE:-1} == 1 ]]; then
  T=$(mktemp -d); build $T $Y/tests/plain/Y1Plain.java $S/y1/src/main/java/exp2/candidate/Y1Job.java
  sed -i 's|DataStream<RowData> rows = null; // TODO: compute y1 from events|DataStream<RowData> rows = Y1Plain.build(events, a);|' $T/src/main/java/exp2/candidate/Y1Job.java
  (cd $T && mvn -q -B -o package > build.log 2>&1) || { tail -20 $T/build.log; exit 1; }
  cp $T/target/candidate.jar $YD/y1-plain.jar
  python3 $Y/tests/plain/gen_compiled.py $YD/campaigns-dev.csv $T/src/main/java/exp2/candidate/CompiledA.java
  sed -i 's|Y1Plain.build(events, a);|Y1Plain.buildWith(events, CompiledA.map());|' $T/src/main/java/exp2/candidate/Y1Job.java
  (cd $T && mvn -q -B -o package > build.log 2>&1) || { tail -20 $T/build.log; exit 1; }
  cp $T/target/candidate.jar $YD/y1-compiled-a.jar; rm -rf $T
  flock /var/tmp/exp2-run.lock timeout 1800 ./run.py gate y1 $YD/y1-compiled-a.jar --quick --label ysb-compiled-check > $YD/compiled-gate.log 2>&1 || true
  say "the same job with table A compiled in, on the gate (must FAIL): $(grep -o 'GATE [A-Z]*' $YD/compiled-gate.log | tail -1)"
  BS_TM_SLOTS=8 flock /var/tmp/exp2-run.lock timeout 5400 ./run.py gate y1 $YD/y1-plain.jar --tests replay,rescale,rescale-4-8,rescale-8-3,pause,restore-pause \
    --drain-end --label ysb-plain-check > $YD/plain-gate.log 2>&1 || true
  say "plain DataStream y1 (validation job) on the full gate: $(grep -o 'GATE [A-Z]*' $YD/plain-gate.log | tail -1); $(grep -oE '\] [a-z0-9-]+: (PASS|FAIL)' $YD/plain-gate.log | tr -d ']' | tr '\n' ' ')"
fi
python3 $Y/profile_ysb.py --topic ysb-dev-p24 --limit 5000000 --campaigns $YD/campaigns-gate.csv > $BS_DATA_PROFILE; say "profile: $(head -1 $BS_DATA_PROFILE)"
python3 $Y/tests/local_flink_check.py explain $YD/y1-plan.txt > /dev/null 2>&1 && cp $YD/y1-plan.txt $S/y1/y1-plan.txt && say "stock plan: $S/y1/y1-plan.txt (EXPLAIN on this VM)" || say "stock plan: EXPLAIN failed; keeping the committed plan"
mkdir -p $BS_BASELINE_DIR
if [[ ${BASELINES:-measure} == measure ]]; then QS="y1" bash $Y/vm_ysb_baselines.sh; say "baseline: $(tail -1 $BS_BASELINE_DIR/baseline-y1.md)"; fi
T=$(mktemp -d); build $T $S/y0/src/main/java/exp2/candidate/Y0Job.java $S/y0/src/main/java/exp2/candidate/Q0Job.java
cp $T/target/candidate.jar $YD/y0-floor.jar
python3 $X/harness/runner/fixedclasses.py pin $T/target/candidate.jar > /tmp/fixed-classes.sha256
sudo cp /tmp/fixed-classes.sha256 /opt/exp2/gate/fixed-classes.sha256; rm -rf $T
say "plumbing hashes: $(wc -l < /opt/exp2/gate/fixed-classes.sha256) classes pinned"
m=$(bash -c ". ~/.config/agent-vm/model.env; echo \$ANTHROPIC_DEFAULT_OPUS_MODEL" 2>/dev/null); [[ $m == aws/claude-opus-5-5 ]] || { say "relay env names model '$m', not aws/claude-opus-5-5"; exit 1; }
if [[ -f ~/.config/agent-vm/model.env ]]; then ln -sf ~/.config/agent-vm/model.env ~/.exp2-agent-env; say "model env: linked"; else say "model env: MISSING (run bench-vm relay)"; fi
{ hostname; nproc; cat ~/fingerprint.json 2>/dev/null; echo; lscpu | grep "Model name"; uname -a; df -h $W; free -g; } > $X/results/ysb/fingerprint.txt 2>&1
say YSB-READY
