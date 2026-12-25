#!/usr/bin/env bash
H=$(cd "$(dirname "$0")" && pwd); V=$(cd $H/../.. && pwd); rm -f /tmp/probe-done
while read -r J; do
  [[ -z $J || $J == \#* ]] && continue
  echo "$(date -u +%H:%M) $J" >> $H/probe-progress.txt
  bash $H/probe_job.sh ${J%%-*} $V/results/agent-runs/$J/src $V/results/agent-runs/$J/frozen-stages1-4 $H/round0/$J > $H/round0-$J.log 2>&1
  echo "$(date -u +%H:%M) $J $(tail -1 $H/round0/$J/summary.txt)" >> $H/probe-progress.txt
done < $1
echo "$(date -u +%H:%M) PROBE-DONE" >> $H/probe-progress.txt; touch /tmp/probe-done
