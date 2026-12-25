#!/usr/bin/env bash
set -uo pipefail
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming
source $X/harness/runner/vm/env.sh
O=$X/build/sweep; mkdir -p $O; touch $O/done.txt
log() { echo "$(date -Is) $*" >> $O/progress.txt; }
bench() {
  local m=${4:-45}
  (cd $X/harness/runner && flock /var/tmp/exp2-run.lock timeout $(( m * 60 + 900 )) ./run.py bench "$1" "$3" --events 220000000 \
    --minutes $m --label "sweep-$1-$2" > $O/$1-$2.log 2>&1)
  local d=$(grep -o '"run_dir": "[^"]*"' $O/$1-$2.log | tail -1 | cut -d'"' -f4)
  [[ -n "$d" ]] && (cd $X/harness/runner && ./nexmark_metric.py "$d") | sed "s/^{/{\"variant\": \"$2\", /" >> $O/results.jsonl
}
while true; do
  task=$(grep -v -x -F -f $O/done.txt $O/tasks.txt 2>/dev/null | grep . | head -1)
  [[ -z "$task" ]] && { sleep 60; continue; }
  read kind q arg <<< "$task"
  log "start $task"
  case $kind in
    stock) bench $q stock stock ${arg:-45} ;;
    agent)
      R=$($X/harness/runner/vm/agent.sh $q | tail -1)
      $X/harness/runner/vm/verify.sh $q "$R" --gate-only > /dev/null 2>&1
      echo "$q $R" >> $O/agent-runs.txt
      log "agent $q: $(cat $R/agent-result.txt 2>/dev/null) | $(grep -h 'GATE' $R/verify/summary.txt 2>/dev/null | tail -1)"
      if grep -q "GATE PASS" $R/verify/summary.txt 2>/dev/null; then
        v=agent${arg:+-$arg}
        cp $R/work/final.jar $X/build/jars/sweep-$v-$q.jar
        bench $q $v $X/build/jars/sweep-$v-$q.jar
      fi ;;
  esac
  echo "$task" >> $O/done.txt
  log "done $task"
done
