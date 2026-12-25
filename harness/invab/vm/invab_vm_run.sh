#!/usr/bin/env bash
# usage: QS="q4:none q4:D q4:U q20:none" invab_vm_run.sh     (env CAP_USD: orchestrate.sh's spend cap, default 150)
set -uo pipefail
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; P=$X/results/invab/progress.txt; mkdir -p $X/results/invab
for e in $QS; do
  q=${e%%:*}; r=${e##*:}
  case $r in none) a=none ;; D) a=bounded_disorder ;; U) a=unique ;; R) a=referential_bound ;; C) a=clustered_arrival ;;
    P) a=punctuation ;; *) echo "$e: unknown restriction; skipped" >> $P; continue ;; esac
  echo "$e start $(date -u +%FT%H:%M) STAGE2_ALLOW=$a" >> $P
  STAGE2_ALLOW=$a QS=$e bash $X/harness/structured/run_queue.sh
  R=$(grep "^$e done " $X/build/progress.txt | tail -1 | awk '{print $4}')
  v="no run directory"
  if [[ -n $R && -d $R ]]; then
    [[ $(cat $R/STAGE2_ALLOW 2>/dev/null) == $a ]] || v="RESTRICTION NOT RECORDED"
    if [[ -f $R/STOPPED ]]; then v="stopped: $(cat $R/STOPPED)"
    elif [[ $v != RESTRICTION* ]]; then v="job; acceptance: $(grep -o 'GATE [A-Z]*' $R/gate-full.log 2>/dev/null | tail -1)"; fi
  fi
  echo "$e done $(date -u +%FT%H:%M) ${R:-none} $v" >> $P
done
echo "INVAB-ALLDONE $(date -u +%FT%H:%M)" >> $P
