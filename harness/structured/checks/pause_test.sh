#!/usr/bin/env bash
# usage: pause_test.sh QUERY JAR WORK OUT [PAUSE_S]   (WORK: the frozen stage1; DEV: the recorded stream)
set -uo pipefail
q=$1; JAR=$2; W=$3; OUT=$4; PAUSE=${5:-60}
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; S=$X/harness/structured; K=$X/../opt/kafka_2.13-4.4.0/bin
DEV=${DEV:-$W/data/dev.jsonl}; mkdir -p $OUT; T=pause-$q-$$
SRC=${SRC:-$(dirname $JAR)/src}; B=$(mktemp -d); mkdir -p $B/src/main/java/exp2/candidate
sed -e "s|\${project.basedir}/../../build/nexmark-gen.jar|$X/build/nexmark-gen.jar|" $X/scaffold/common/pom.xml > $B/pom.xml
cp -r $SRC/main/java/exp2/candidate/. $B/src/main/java/exp2/candidate/; cp $S/checks/pause/Plumbing.java $B/src/main/java/exp2/candidate/Plumbing.java
cp $X/scaffold/common/src/main/java/exp2/candidate/OwnedState.java $B/src/main/java/exp2/candidate/OwnedState.java
(cd $B && mvn -q -B -o package > $OUT/build.log 2>&1) || { echo "pause-${PAUSE}s: build failed; verdict: harness" | tee $OUT/verdict.txt; exit 1; }
JAR=$B/target/candidate.jar
n=$(wc -l < $DEV); h=$((n / 2)); head -n $h $DEV > $OUT/first.jsonl; tail -n +$((h + 1)) $DEV > $OUT/second.jsonl
stops=$(cut -f1 $DEV | sort -n | uniq -c | awk '{printf "%s%s:%s", (NR>1?",":""), $2, $1}')
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $T --partitions 4 --replication-factor 1 >/dev/null
java -cp "$S/lib:$X/harness/oracle/target/harness.jar" Produce $OUT/first.jsonl $T > /dev/null
python3 $S/checks/make_ref.py $W $q $DEV $OUT/ref.json > /dev/null
(cd $X/harness/runner && source vm/env.sh && BS_STOP_OFFSETS=$stops BS_EXPECT_RECORDS=$n BS_IDLE_S=$((PAUSE * 4)) \
   timeout 1500 ./run.py gate $q $JAR --quick --topic $T --ref $OUT/ref.json --label pause) > $OUT/gate.log 2>&1 &
G=$!
for i in $(seq 1 120); do grep -q 'replay' $OUT/gate.log 2>/dev/null && break; d=$(ls -td $X/build/runs/*-gate-$q-pause-* 2>/dev/null | head -1); [[ -n "$d" && -n "$(ls $d/*.submit.log 2>/dev/null)" ]] && break; sleep 2; done
sleep 30; sleep $PAUSE
java -cp "$S/lib:$X/harness/oracle/target/harness.jar" Produce $OUT/second.jsonl $T > /dev/null
wait $G
g=$(grep -o 'GATE [A-Z]*' $OUT/gate.log | tail -1); d=$(grep -o '"run_dir": "[^"]*"' $OUT/gate.log | tail -1 | cut -d'"' -f4)
fired=0; [[ -n "$d" ]] && grep -rqs "guard: " $d/flink-logs && fired=1
if [[ $g == "GATE PASS" ]]; then v=exact; elif [[ $fired == 1 ]]; then v=stopped; else v=WRONG; fi
echo "pause-${PAUSE}s: $g; guard fired: $fired; verdict: $v" | tee $OUT/verdict.txt
$K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $T >/dev/null 2>&1; rm -f $OUT/first.jsonl $OUT/second.jsonl
