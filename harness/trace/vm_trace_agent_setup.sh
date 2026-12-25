#!/usr/bin/env bash
# usage: vm_trace_agent_setup.sh
set -euo pipefail
W=/home/ec2-user/agent-vm/workspace; X=$W/bespoke-streaming; TR=/home/ec2-user/trace; F=$X/harness/trace/structured
cd $TR
avail=$(df -BG --output=avail $TR | tail -1 | tr -dc 0-9); (( avail >= 100 )) || { echo "only ${avail} GB free on $TR; need 100"; exit 1; }
sha256sum -c --quiet SHA256SUMS && echo "event files: checksums OK"
bash $X/harness/runner/vm/install.sh; bash $X/harness/trace/vm/install_trace.sh
for d in $X/harness/structured/lib $F/lib; do (cd $d && javac -cp $X/harness/oracle/target/harness.jar Produce.java); done
source $X/harness/runner/vm/env.sh; source $X/harness/trace/vm/trace-env.sh; K=$BS_KAFKA_HOME/bin
mk() {
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $1 > /dev/null 2>&1 || true; sleep 3
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $1 --partitions $2 --replication-factor 1 > /dev/null
  for i in $(seq 30); do [[ $($K/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $1 2>/dev/null | grep -c 'Leader: 1') == $2 ]] && break; sleep 1; done; sleep 5
  java -cp "$F/lib:$X/harness/oracle/target/harness.jar" Produce $3 $1 > /dev/null
  local want=$(wc -l < $3) got=$($K/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $1 | awk -F: '{s += $3} END {print s}')
  [[ $want == $got ]] && echo "$1: $got records in $2 partitions" || { echo "$1: $got records, expected $want"; exit 1; }
}
mk trace-dev-p24 24 $TR/gate-p24.jsonl
mk trace-bench 4 $TR/replay.jsonl
mkdir -p $W/data/streams && cp $TR/gate-p24.jsonl $W/data/streams/trace-dev-p24.jsonl
mkdir -p $X/build/refs $X/results
cd $X/harness/runner
for q in t0 t1 t2 t3; do python3 sql_reference.py $q trace-dev-p24 $X/build/refs/ref-$q-trace-dev-p24.json 2>&1 | tail -1; done
python3 - $X/build/refs $TR/refs-py <<'PY'
import json, sys
for q in ("t1", "t2", "t3"):
    a = json.load(open(f"{sys.argv[1]}/ref-{q}-trace-dev-p24.json")); b = json.load(open(f"{sys.argv[2]}/ref-{q}-gate.json"))
    same = a["rows"] == b["rows"] and a.get("hash") == b.get("hash")
    print(f"{q}: Flink batch and pure Python {'AGREE' if same else 'DIFFER'}")
    if not same: sys.exit(1)
PY
python3 $X/harness/trace/profile_trace.py --topic trace-dev-p24 --limit 5000000 > $BS_DATA_PROFILE; head -3 $BS_DATA_PROFILE
mkdir -p $BS_BASELINE_DIR
if [[ ${BASELINES:-v61} == measure ]]; then QS="t1 t2 t3" bash $X/harness/trace/vm_trace_baselines.sh
else cp $X/harness/trace/baselines/baseline-t*.md $BS_BASELINE_DIR/; fi
S=$X/harness/trace/scaffold; T=$(mktemp -d); mkdir -p $T/src/main/java/exp2/candidate
sed "s|\${project.basedir}/../../build/nexmark-gen.jar|/opt/exp2/lib/nexmark-gen.jar|" $S/common/pom.xml > $T/pom.xml
cp $S/agent-env/Plumbing.java $S/common/src/main/java/exp2/candidate/Rows.java $S/t0/src/main/java/exp2/candidate/T0Job.java \
   $S/t0/src/main/java/exp2/candidate/Q0Job.java $X/scaffold/common/src/main/java/exp2/candidate/OwnedState.java $T/src/main/java/exp2/candidate/
(cd $T && mvn -q -B -o package > build.log 2>&1) || { tail -20 $T/build.log; exit 1; }
cp $T/target/candidate.jar $TR/t0-floor.jar
python3 $X/harness/runner/fixedclasses.py pin $T/target/candidate.jar > /tmp/fixed-classes.sha256
sudo cp /tmp/fixed-classes.sha256 /opt/exp2/gate/fixed-classes.sha256; cat /opt/exp2/gate/fixed-classes.sha256; rm -rf $T
( umask 077; cp ~/stage/model.env ~/.exp2-agent-env ); rm -f ~/stage/model.env
mkdir -p $X/build/structured-runs $X/results/trace
{ hostname; nproc; T=$(curl -s -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 60")
  curl -s -H "X-aws-ec2-metadata-token: $T" http://169.254.169.254/latest/meta-data/instance-id; echo; lscpu; uname -a; df -h $TR; free -g; } > $X/results/trace/fingerprint.txt 2>&1
echo TRACE-V71-READY
