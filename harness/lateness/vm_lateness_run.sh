#!/usr/bin/env bash
# usage: QS="t4:1" vm_lateness_run.sh
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; P=$X/results/lateness/progress.txt; mkdir -p $X/results/lateness
grep -q LATENESS-READY ~/lateness-setup.log || { echo "setup not finished (~/lateness-setup.log)"; exit 1; }
QS="$QS" bash $X/harness/lateness/vm_lateness_run_attempt.sh
[[ -f ~/stage/STOP ]] || MEASURE_NEW=0 bash $X/harness/trace/vm_trace_probes.sh
echo "LATE721-PROBED $(date -u +%H:%M)" >> $P
