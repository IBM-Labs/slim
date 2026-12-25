#!/usr/bin/env bash
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; S=$X/harness/structured; O=~/tg; mkdir -p $O $X/build/refs
cd $X/harness/runner && source vm/env.sh; export BS_TM_SLOTS=8; KT="$BS_KAFKA_HOME/bin/kafka-topics.sh --bootstrap-server localhost:9092"; T=nexmark-dev2-p24
if ! $KT --list | grep -qx $T; then $KT --create --topic $T --partitions 24 --replication-factor 1 >/dev/null
  java -cp "$S/lib:$X/harness/oracle/target/harness.jar" Produce ~/gate-nexmark-dev2-p24.jsonl $T > /dev/null; fi
for q in ${QS:-q0 q1 q2 q10 q14 q21 q22}; do
  ref=$X/build/refs/ref-$q-$T.json; [[ -s $ref ]] || python3 sql_reference.py $q $T $ref > $O/$q-ref.log 2>&1
  BS_SQL_VARIANT=tuned timeout 5400 python3 run.py gate $q stock --tests replay,rescale,rescale-8-3 --label tuned > $O/$q.log 2>&1
  echo "tuned $q $(grep -o 'GATE [A-Z]*' $O/$q.log | tail -1) $(grep -E '^\[run [0-9:]+\] (replay|rescale[-0-9]*):' $O/$q.log | sed 's/^\[run [0-9:]*\] //' | awk '{print $1, $2}' | tr '\n' ' ') $(date -u +%H:%M)" >> $O/summary.txt
done
echo DONE >> $O/summary.txt
