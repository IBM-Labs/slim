#!/usr/bin/env bash
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; P=$X/results/ysb/progress.txt; F=$X/results/ysb/faults.txt
source $X/harness/runner/vm/env.sh; source $X/harness/ysb/vm/ysb-env.sh
FB=$BS_YSB_DIR/faultbase-4m.jsonl
grep -E '^y1:[0-9]+ done ' $P | while read -r qt _ _ R; do
  q=${qt%%:*}
  [[ -f $R/work-final/final.jar && -d $R/frozen ]] || { echo "$qt: no finished job ($R)" >> $F; continue; }
  [[ -f $R/violations/DONE ]] && continue
  echo "$qt start $(date -u +%H:%M) $R" >> $F
  P2=$(mktemp); grep -E '^(pause|restore-pause): ' $R/violations/violations.txt > $P2 2>/dev/null
  rm -rf $R/violations; DEV=$FB bash $X/harness/ysb/structured/checks/violation_gate.sh $q $R/work-final/final.jar $R/frozen $R/violations > $R/violations.log 2>&1
  cat $P2 >> $R/violations/violations.txt; rm -f $P2; touch $R/violations/DONE
  echo "$qt done $(date -u +%H:%M) $(grep -c 'verdict: exact' $R/violations/violations.txt) exact, $(grep -c 'verdict: stopped' $R/violations/violations.txt) stopped, $(grep -c 'verdict: WRONG' $R/violations/violations.txt) WRONG, $(grep -c 'verdict: error' $R/violations/violations.txt) error, $(grep -c skipped $R/violations/violations.txt) skipped" >> $F
done
echo "FAULTS-ALLDONE $(date -u +%H:%M)" >> $F
