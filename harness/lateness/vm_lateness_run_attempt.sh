#!/usr/bin/env bash
# usage: QS="t4:1" vm_lateness_run_attempt.sh   (or t5:A)      (one attempt per VM; env CAP_USD (default 35), FAULTS)
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; P=$X/results/lateness/progress.txt; mkdir -p $X/results/lateness
for qt in $QS; do [[ $qt == t[456]:* ]] || { echo "vm_lateness_run_attempt.sh runs t4, t5, t6 only ($qt)"; exit 2; }; done
echo "pipeline $QS start $(date -u +%H:%M)" >> $P
QS="$QS" MEASURE=0 FAULTS=${FAULTS:-1} CAP_USD=${CAP_USD:-35} bash $X/harness/trace/vm_trace_run_attempts.sh
for qt in $QS; do
  R=$(grep "^$qt done " $X/results/trace/progress.txt | tail -1 | awk '{print $4}')
  st=$([[ -f $R/DONE && ! -f $R/STOPPED && -f $R/work-final/final.jar ]] && echo "job ready" || echo "NO JOB")
  echo "pipeline $qt done $(date -u +%H:%M) $R: $st; gate: $(grep -o 'GATE [A-Z]*' $R/gate-full.log 2>/dev/null | tail -1)" >> $P
done
echo "PIPELINE-ALLDONE $(date -u +%H:%M)" >> $P
