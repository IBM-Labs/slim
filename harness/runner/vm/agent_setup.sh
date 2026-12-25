#!/usr/bin/env bash
# usage: agent_setup.sh   (env: TOPIC_SUMS = "TOPIC:SHA256 TOPIC:SHA256" from the driver; TOPICS = the gate topics to
set -euo pipefail
W=/home/ec2-user/agent-vm/workspace; X=$W/bespoke-streaming
bash $X/harness/runner/vm/install.sh
cd $X/harness/structured/lib && javac -cp "$X/build/v2/nexmark-flink.jar:$X/../opt/flink-2.3.0/lib/*" Dump.java \
  && javac -cp ../../oracle/target/harness.jar Produce.java
cd $X; source harness/runner/vm/env.sh; K=$BS_KAFKA_HOME/bin
for t in ${TOPICS:-nexmark-dev-p24 nexmark-dev2-p24}; do
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $t > /dev/null 2>&1 || true
  sleep 3
  $K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $t --partitions 24 --replication-factor 1 > /dev/null
  for i in $(seq 30); do [[ $($K/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $t 2>/dev/null | grep -c 'Leader: 1') == 24 ]] && break; sleep 1; done; sleep 5
  java -cp "$X/harness/structured/lib:$X/harness/oracle/target/harness.jar" Produce ~/stage/$t.jsonl $t > /dev/null
  bash harness/runner/vm/export_topic.sh $t > /dev/null
  s=$(sort $W/data/streams/$t.jsonl | sha256sum | cut -c1-64)
  want=$(tr ' ' '\n' <<< "$TOPIC_SUMS" | awk -F: -v t=$t '$1==t {print $2}')
  [[ $s == $want ]] && echo "$t: content identical to the driver's" || { echo "$t: CONTENT DIFFERS ($s vs $want)"; exit 1; }
  rm -f ~/stage/$t.jsonl
done
T=$(mktemp -d); mkdir -p $T/src/main/java/exp2/candidate
sed -e "s|\${project.basedir}/../../build/nexmark-gen.jar|$X/build/nexmark-gen.jar|" $X/scaffold/common/pom.xml > $T/pom.xml
cp $X/scaffold/agent-env/Plumbing.java $T/src/main/java/exp2/candidate/Plumbing.java
cp $X/scaffold/common/src/main/java/exp2/candidate/OwnedState.java $T/src/main/java/exp2/candidate/OwnedState.java
(cd $T && mvn -q -B -o package > build.log 2>&1) || { tail -20 $T/build.log; exit 1; }
python3 $X/harness/runner/fixedclasses.py pin $T/target/candidate.jar > /tmp/fixed-classes.sha256
sudo cp /tmp/fixed-classes.sha256 /opt/exp2/gate/fixed-classes.sha256; cat /opt/exp2/gate/fixed-classes.sha256
( umask 077; cp ~/stage/model.env ~/.exp2-agent-env ); rm -f ~/stage/model.env
mkdir -p $X/build/structured-runs
echo AGENT-SETUP-DONE
