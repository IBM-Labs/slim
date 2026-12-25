#!/usr/bin/env bash
# usage: local_e2e.sh STREAM.jsonl [LS]     (STREAM: partition<TAB>json on 4 partitions, e.g. dropoff/gate.jsonl;
set -uo pipefail
S=$(readlink -f $1); LS=${2:-"0 0p 3600"}; Q=${Q:-t4}
H=$(cd "$(dirname "$0")/.." && pwd); X=$(cd $H/../.. && pwd); WS=${WS:-$(cd $X/.. && pwd)}
E=${E2E_DIR:-/tmp/lateness-e2e}; mkdir -p $E/runs $E/scratch $E/refs $E/kafka-logs $E/kafka-data $E/produce
export BS_REPO=$X BS_FLINK_HOME=$WS/opt/flink-2.3.0 BS_KAFKA_HOME=$WS/opt/kafka_2.13-4.4.0 BS_KAFKA=localhost:9092
export BS_TM_LAUNCH=plain BS_TM_CPUS= BS_OTHER_CPUS= BS_TM_PROCESS=4g BS_RUNS=$E/runs BS_SCRATCH=$E/scratch BS_REFS=$E/refs
export BS_SQL_DIR=$X/harness/trace/sql BS_NEXMARK_GEN_JAR=$WS/opt/nexmark-gen/nexmark-gen.jar
export BS_ORACLE_JAR=${ORACLE_JAR:-$X/harness/oracle/target/harness.jar}
KH=$BS_KAFKA_HOME; KT="$KH/bin/kafka-topics.sh --bootstrap-server localhost:9092"
cat > $E/kafka.properties <<P
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=localhost:9093
listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://localhost:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=$E/kafka-data
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
transaction.max.timeout.ms=3600000
P
if (exec 3<>/dev/tcp/127.0.0.1/9092) 2>/dev/null; then
  pgrep -f "$E/kafka.properties" > /dev/null || { echo "port 9092 is taken by another broker (not this test's): not using it"; exit 1; }
else
  [[ -f $E/kafka-data/meta.properties ]] || $KH/bin/kafka-storage.sh format -t $($KH/bin/kafka-storage.sh random-uuid) -c $E/kafka.properties --standalone > /dev/null
  LOG_DIR=$E/kafka-logs KAFKA_HEAP_OPTS="-Xmx1g -Xms1g" $KH/bin/kafka-server-start.sh -daemon $E/kafka.properties; sleep 15
  STARTED=1
fi
$KT --list > /dev/null || { echo "Kafka did not start"; exit 1; }
javac -d $E/produce -cp $BS_ORACLE_JAR $X/harness/trace/structured/lib/Produce.java
T=lat-e2e; $KT --delete --topic $T > /dev/null 2>&1; sleep 2; $KT --create --topic $T --partitions 4 --replication-factor 1 > /dev/null; sleep 3
java -cp "$E/produce:$BS_ORACLE_JAR" Produce $S $T > /dev/null
echo "topic $T: $(wc -l < $S) records"
FULL=$E/refs/ref-$Q-full.json; python3 $X/harness/trace/structured/tests/py_reference_trace.py $Q $S $FULL
J=$E/job; rm -rf $J; mkdir -p $J/src/main/java/exp2/candidate
cp $X/harness/trace/scaffold/agent-env/Plumbing.java $X/harness/trace/scaffold/common/src/main/java/exp2/candidate/Rows.java \
   $H/test/${Q^^}Job.java $J/src/main/java/exp2/candidate/
for L in $LS; do
  step=$([[ $L == *p ]] && echo 0 || echo ${STEP_MS:-10000})
  python3 $H/apply_lateness.py $J $E/jars/L$L --lateness-ms $((${L%p} * 1000)) --watermark-step-ms $step --query $Q --sites $H/test/sites-test.json \
    ${ALIGN_DRIFT_MS:+--align-drift-ms $ALIGN_DRIFT_MS --align-update-ms ${ALIGN_UPDATE_MS:-10}} \
    --gen-jar $BS_NEXMARK_GEN_JAR | tail -1
done
cd $X/harness/runner; sed 's/^\(\s*\)delete_topic(out)$/\1pass  # keep the output topic/' run.py > $E/run_keep.py
cp $E/run_keep.py ./run_keep_e2e.py
OUT=$E/out; rm -rf $OUT; mkdir -p $OUT/checks; : > $OUT/check.txt
for L in stock $LS; do
  n=$([[ $L == stock ]] && echo stock || echo L$L); c=$([[ $L == stock ]] && echo stock || echo $E/jars/L$L/$Q.jar); lg=$E/$n.log
  BS_REPLAY_TIMEOUT_S=1800 python3 run_keep_e2e.py gate $Q $c --quick --topic $T --ref $FULL --label e2e-$n > $lg 2>&1
  rd=$(grep -o '"run_dir": "[^"]*"' $lg | tail -1 | cut -d'"' -f4); o=g-$(basename "$rd")-replay; g=$(grep -o 'GATE [A-Z]*' $lg | tail -1)
  ck=$(python3 $H/lateness_check.py admitted "$rd" $FULL $OUT/checks/$n-ref-admitted.json); echo "$ck" > $OUT/checks/$n-set-aside.json
  nd=$(python3 -c "import json,sys; d=json.loads(sys.argv[1]); print('n/a' if d.get('errors') else d['set_aside'])" "$ck" 2>/dev/null || echo n/a)
  if [[ $nd == n/a ]]; then v="WRONG (set-aside counts inconsistent with the input)"
  elif [[ $g == "GATE PASS" && $nd == 0 ]]; then v=exact
  elif [[ $g == "GATE PASS" ]]; then v="WRONG (whole-input answer, $nd reported)"
  elif python3 sql_check.py $Q $o $OUT/checks/$n-ref-admitted.json > $OUT/checks/$n-admitted-check.txt 2>&1 && [[ $nd -gt 0 ]]; then v=exact-admitted
  else v=WRONG; fi
  echo "$n: set aside $nd; $g; verdict: $v; run $(basename "$rd"); per day $(python3 -c "import json,sys; print(json.loads(sys.argv[1])['per_day'])" "$ck")" | tee -a $OUT/check.txt
  $KT --delete --topic $o > /dev/null 2>&1
done
L=$(echo $LS | awk '{print $1}')
BS_BENCH_TOPIC=$T BS_STATE_PROBE=1 python3 run.py bench $Q $E/jars/L$L/$Q.jar --events $(wc -l < $S) --minutes 5 --label e2e-bench > $E/bench.log 2>&1
rd=$(grep -o '"run_dir": "[^"]*"' $E/bench.log | tail -1 | cut -d'"' -f4)
python3 $H/lateness_metrics.py $rd job $L | tee $OUT/measure.txt
python3 $H/lateness_report.py $OUT | tee $OUT/REPORT.md
rm -f run_keep_e2e.py
[[ -n ${STARTED:-} && -z ${KEEP_KAFKA:-} ]] && pkill -f "$E/kafka.properties"
echo E2E-DONE
