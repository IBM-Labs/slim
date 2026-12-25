#!/usr/bin/env bash
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; P=$X/build/progress.txt
for qt in $QS; do
  q=${qt%%:*}; echo "$qt start $(date -u +%H:%M)" >> $P
  FJ=/home/ec2-user/stage/restjars/sweep-agent-q0.jar; [[ -n "${NO_SPEED:-}" ]] && FJ=
  SKIP_FAULTS=${SKIP_FAULTS-1} FLOOR_JAR=$FJ SPEED_ROUNDS=2 STAGE5_USD=8 bash $X/harness/structured/orchestrate.sh $q > $X/build/structured-$qt.log 2>&1
  R=$(ls -td $X/build/structured-runs/$q-* | head -1); echo "$qt done $(date -u +%H:%M) $R" >> $P
done
echo ALLDONE >> $P
