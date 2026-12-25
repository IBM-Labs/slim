#!/usr/bin/env bash
# usage: file_speed_rounds.sh QUERY-slim-N ...   (jars build/slim-jars/gate/; the faults of the
X=${X:-$PWD}
for n in "$@"; do
  D=$X/results/agent-runs/$n; L=$X/build/cluster-speed/$n; k=$(grep -c '^.* round [0-9]*: ' $L/log.txt)
  kept=$(grep KEPT $L/log.txt | tail -1 | awk '{print $NF}')
  [[ -n $kept ]] || { echo "$n: no KEPT line"; continue; }
  [[ -f $D/RUN-history/filed ]] && { echo "$n: already filed"; continue; }
  python3 - "$D" "$L" <<'PY'
import json, sys, glob, os
D, L = sys.argv[1:]
s = json.load(open(f'{D}/stages.json')); rounds = []
for r in sorted(glob.glob(f'{L}/round*/stages.json')):
    rounds.append({'round': int(r.split('/round')[1].split('/')[0]), 'stages': json.load(open(r))['stages']})
s['speed_rounds'] = rounds; json.dump(s, open(f'{D}/stages.json', 'w'), indent=1)
PY
  if [[ $kept == $D/src ]]; then echo "$n: filed job kept (rounds recorded)"; touch $D/RUN-history-none; continue; fi
  r=$(echo $kept | sed -E 's|.*/(round[0-9]+)/work-final/src|\1|'); R=$L/$r
  mkdir -p $D/RUN-history; for x in src stage5 REPORT.md gate-full.log; do [[ -e $D/$x ]] && mv $D/$x $D/RUN-history/; done
  cp $X/build/slim-jars/gate/$n.jar $D/RUN-history/filed.jar
  cp -r $R/work-final/src $R/work-final/stage5 $D/; cp $R/work-final/REPORT.md $D/ 2>/dev/null; cp $R/gate-full.log $D/
  cp $L/final-${r#round}.jar $X/build/slim-jars/gate/$n.jar 2>/dev/null || cp $L/final-r${r#round}.jar $X/build/slim-jars/gate/$n.jar
  cp $L/log.txt $D/RUN-history/speed-rounds.txt; touch $D/RUN-history/filed
  echo "speed rounds on the reference cluster (DECISIONS 38): kept $r, $(grep KEPT $L/log.txt | awk '{print $3}') CPU s on rc2" >> $D/RUN.txt
  rm -f $D/violations.done; echo "$n: filed $r"
done
