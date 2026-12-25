#!/usr/bin/env bash
tck=$(getconf CLK_TCK); total=0
for p in $(jps -l | awk '$2=="org.apache.flink.runtime.taskexecutor.TaskManagerRunner" {print $1}'); do
  for q in $p $(pgrep -P $p); do
    [[ -r /proc/$q/stat ]] || continue
    t=$(sed 's/^.*) //' /proc/$q/stat | awk '{print $12+$13+$14+$15}')
    total=$((total + t))
  done
done
python3 -c "print($total/$tck)"
