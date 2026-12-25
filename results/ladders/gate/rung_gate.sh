#!/usr/bin/env bash
# usage: rung_gate.sh Q ...   (jars ~/rungs/QQ-rK.jar)  -> ~/rungs/${OUTN:-slim}/{QQ-rK.log,summary.txt}
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; O=~/rungs/${OUTN:-slim}; mkdir -p $O
cd $X/harness/runner && source vm/env.sh; export BS_TM_SLOTS=8
[[ -n ${BS_GATE_DAY:-} ]] || { echo "BS_GATE_DAY is not set (vm/env.sh): not an agent machine with the day stream" | tee -a $O/summary.txt; exit 1; }
for q in "$@"; do
  for t in nexmark-dev2-p24 $BS_GATE_DAY; do
    [[ -s $X/build/refs/ref-$q-$t.json ]] || { echo "$q: no exact answer on $t (prep_query.sh $q)" | tee -a $O/summary.txt; continue 2; }
  done
  for j in $(ls ~/rungs/$q-r*.jar | sort); do r=$(basename $j .jar)
    flock /var/tmp/exp2-run.lock timeout 7200 python3 run.py gate $q $j --tests ${TESTS:-replay,rescale,rescale-8-3} --label rung721 > $O/$r.log 2>&1
    echo "$r: $(grep -o 'GATE [A-Z]*' $O/$r.log | tail -1); $(grep -E '^\[run [0-9:]+\] (day-)?(replay|rescale[-0-9]*):' $O/$r.log | sed 's/^\[run [0-9:]*\] //' | cut -c1-60 | tr '\n' ';') $(date -u +%H:%M)" >> $O/summary.txt
  done
done
echo "DONE $*" >> $O/summary.txt
