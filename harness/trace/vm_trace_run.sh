#!/usr/bin/env bash
# usage: QS="t1:1 t1:2" vm_trace_run.sh        (env CAP_USD, default 35)
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; P=$X/results/trace/progress.txt; mkdir -p $X/results/trace
grep -q TRACE721-READY ~/trace721-setup.log || { echo "setup not finished (~/trace721-setup.log)"; exit 1; }
QS="$QS" MEASURE=0 FAULTS=1 CAP_USD=${CAP_USD:-35} bash $X/harness/trace/vm_trace_run_attempts.sh
for qt in $QS; do
  [[ -f ~/stage/STOP ]] && { echo "STOP file: no measurement of $qt" >> $P; continue; }
  R=$(grep "^$qt done " $P | tail -1 | awk '{print $4}'); [[ -n $R ]] || continue
  echo "MEASURE $qt start $(date -u +%H:%M) $R" >> $P
  bash $X/harness/trace/vm_trace_measure.sh $qt $R
  echo "MEASURE $qt done $(date -u +%H:%M)" >> $P
done
echo "TRACE721-ALLDONE $(date -u +%H:%M)" >> $P
