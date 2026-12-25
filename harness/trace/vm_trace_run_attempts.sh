#!/usr/bin/env bash
# Progress: results/trace/progress.txt. usage: QS="t1:1 t3:2" vm_trace_run_attempts.sh
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; O=$X/results/trace-runs; P=$O/progress.txt; mkdir -p $O
source $X/harness/runner/vm/env.sh; source $X/harness/trace/vm/trace-env.sh
for qt in $QS; do
  q=${qt%%:*}; [[ -f ~/stage/STOP ]] && { echo "STOP file: skipping $qt" >> $P; continue; }
  echo "$qt start $(date -u +%H:%M)" >> $P
  SKIP_FAULTS=1 CAP_USD=${CAP_USD:-35} FLOOR_JAR=$BS_TRACE_DIR/t0-floor.jar SPEED_ROUNDS=2 SPEED_FACTOR=3 STAGE5_USD=8 \
    bash $X/harness/trace/structured/orchestrate.sh $q > $X/build/structured-$qt-trace.log 2>&1
  R=$(ls -td $X/build/structured-runs/$q-* | head -1); echo "$qt done $(date -u +%H:%M) $R" >> $P
done
if [[ ${MEASURE:-1} == 1 ]]; then
  for qt in $QS; do R=$(grep "^$qt done " $P | tail -1 | awk '{print $4}'); [[ -n $R ]] && bash $X/harness/trace/vm_trace_measure.sh $qt $R; done
fi
[[ ${FAULTS:-1} == 1 ]] && bash $X/harness/trace/vm_trace_faults.sh
echo "ALLDONE $(date -u +%H:%M)" >> $P
