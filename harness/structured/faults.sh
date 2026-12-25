#!/usr/bin/env bash
# usage: faults.sh
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; P=$X/build/progress.txt; F=$X/build/faults.txt
FB=$X/build/faultbase-4m.jsonl
[[ -s $FB ]] || (cd $X/harness/structured/lib && java -cp ".:$X/build/v2/nexmark-flink.jar:$X/../opt/flink-2.3.0/lib/*" Dump 4000000 4 $FB.tmp 2>/dev/null && mv $FB.tmp $FB)
grep -E '^q[0-9]+:[12] done ' $P | while read -r qt _ _ R; do
  q=${qt%%:*}
  [[ -f $R/work-final/final.jar && -d $R/frozen ]] || { echo "$qt: no finished job ($R)" >> $F; continue; }
  [[ -f $R/violations/DONE ]] && continue
  echo "$qt start $(date -u +%H:%M) $R" >> $F
  P2=$(mktemp); grep -E '^(pause|restore-pause): ' $R/violations/violations.txt > $P2 2>/dev/null
  rm -rf $R/violations; DEV=$FB bash $X/harness/structured/checks/violation_gate.sh $q $R/work-final/final.jar $R/frozen $R/violations > $R/violations.log 2>&1
  cat $P2 >> $R/violations/violations.txt; rm -f $P2
  touch $R/violations/DONE
  echo "$qt done $(date -u +%H:%M) $(grep -c 'verdict: exact' $R/violations/violations.txt) exact, $(grep -c 'verdict: stopped' $R/violations/violations.txt) stopped, $(grep -c 'verdict: WRONG' $R/violations/violations.txt) WRONG, $(grep -c skipped $R/violations/violations.txt) skipped" >> $F
done
echo "FAULTS-ALLDONE $(date -u +%H:%M)" >> $F
