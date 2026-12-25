#!/usr/bin/env bash
while true; do
  t=$(date +%s.%N)
  for p in $(jps -l 2>/dev/null | awk '$2=="org.apache.flink.runtime.taskexecutor.TaskManagerRunner" {print $1}'); do
    r=$(awk '/VmRSS/ {print $2}' /proc/$p/status 2>/dev/null)
    h=$(jstat -gc $p 2>/dev/null | awk 'NR==2 {printf "%.0f", $3+$4+$6+$8}')
    echo "$t $p ${r:-0} ${h:-0}"
  done >> ~/memsample.txt
  sleep 1
done
