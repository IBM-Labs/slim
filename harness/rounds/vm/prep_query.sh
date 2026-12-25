#!/usr/bin/env bash
# PREP-FAILED as its last line.  usage: prep_query.sh QUERY
set -uo pipefail
q=$1; X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; O=$X/results/invab; cd $X/harness/runner; source vm/env.sh
if [[ -s $X/build/refs/ref-$q-nexmark-dev2-p24.json && -s $X/build/refs/ref-$q-$BS_GATE_DAY.json ]] \
   && grep -q '\] day-replay: PASS' $O/stock-gate-$q.log 2>/dev/null && grep -q '\] replay: PASS' $O/stock-gate-$q.log; then
  echo "$q: exact answers and stock's check already on this VM ($O/stock-gate-$q.log)"; echo PREP-OK; exit 0
fi
ORACLE_TOPICS=nexmark-dev2 bash make_refs.sh $q > $O/refs-$q.log 2>&1
for t in nexmark-dev2-p24 $BS_GATE_DAY; do
  f=$X/build/refs/ref-$q-$t.json; [[ -s $f ]] || { echo "$q: no $f"; echo PREP-FAILED; exit 1; }
  L=$([[ $t == nexmark-dev2-p24 ]] && echo $X/setup/pins/gate-refs-p24.txt || echo $X/setup/pins/gate-refs-p24-day.txt)
  s=$(sha256sum $f | cut -c1-64); w=$(awk -v f=$(basename $f) '$3==f {print $1}' $L)
  [[ $s == $w ]] && echo "$q $t: exact answer sha256 = $(basename $L)" || echo "$q $t: sha256 differs from $(basename $L) (judged by stock)"
done
flock /var/tmp/exp2-run.lock timeout 3600 ./run.py gate $q stock --quick --label prep-stock-check > $O/stock-gate-$q.log 2>&1
t=$(grep -oE '\] (day-)?replay: (PASS|FAIL)' $O/stock-gate-$q.log | sed 's/^\] //' | paste -sd, -)
echo "$q: stock Flink on the gate: $(grep -o 'GATE [A-Z]*' $O/stock-gate-$q.log | tail -1) ($t)"
[[ $q == q12 || $t == "replay: PASS,day-replay: PASS" ]] && echo PREP-OK || echo PREP-FAILED
