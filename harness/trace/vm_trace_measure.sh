#!/usr/bin/env bash
# usage: vm_trace_measure.sh QUERY:ATTEMPT RUN_DIR       -> results/trace/measure.txt, one JSON line per run
qt=$1; R=$2; q=${qt%%:*}
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; O=$X/results/trace-runs; M=$O/measure.txt; mkdir -p $O/logs
source $X/harness/runner/vm/env.sh; source $X/harness/trace/vm/trace-env.sh
J=$R/final-kept.jar; [[ -f $J ]] || J=$R/work-final/final.jar
if [[ ! -f $J || ! -f $R/DONE || -f $R/STOPPED ]]; then echo "$qt: no finished job in $R; not measured" >> $M; exit 0; fi
cp $J $O/$q-${qt##*:}.jar
cd $X/harness/runner
N=$(cat $BS_TRACE_DIR/replay.count 2>/dev/null | awk '{print $3}'); N=${N:-221947324}
for arm in stock job job stock; do
  c=$([[ $arm == stock ]] && echo stock || echo $O/$q-${qt##*:}.jar)
  L=$O/logs/$q-${qt##*:}-$arm-$(date +%H%M%S).log
  flock /var/tmp/exp2-run.lock timeout 6000 ./run.py bench $q $c --events $N --minutes 90 --label trace-$arm > $L 2>&1
  d=$(grep -o '"run_dir": "[^"]*"' $L | tail -1 | cut -d'"' -f4)
  echo "$qt $arm $(date -u +%H:%M) $([[ -n "$d" ]] && ./nexmark_metric.py "$d")" >> $M
done
