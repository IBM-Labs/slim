#!/usr/bin/env bash
# usage: fault_eval.sh RUN...   (RUN = build/structured-runs/RUN, a kept round's directory)
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; F=$X/results/setaside-fix; GL=$X/harness/invab
O=$X/results/safety-round/eval; mkdir -p $O $X/build/fix-jars/strict $X/build/fix-jars/setaside; P=$O/progress.txt
for run in "$@"; do
  R=$X/build/structured-runs/$run; mkdir -p $X/results/agent-runs/$run; ln -sfn $R/frozen $X/results/agent-runs/$run/frozen-stages1-4
  cp $R/work-final/final.jar $X/build/fix-jars/strict/$run.jar
  T=$(mktemp -d); mkdir -p $T/results/agent-runs/job; cp -r $R/work-final/src $T/results/agent-runs/job/src
  sed "s|^X = Path('/REPO')|X = Path('$T')|" $GL/dropmode/make_dropmode.py > $T/make_dropmode.py
  python3 $T/make_dropmode.py $T/drop job > $O/$run-patch.txt 2>&1 && python3 $X/harness/invab/dropmode/dropmode_helper.py $T/drop/job >> $O/$run-patch.txt 2>&1
  mkdir -p $T/b; cp $R/work-final/pom.xml $T/b/; cp -r $T/drop/job/src $T/b/
  (cd $T/b && mvn -q -B -o package -DskipTests > $O/$run-build.log 2>&1) && cp $T/b/target/candidate.jar $X/build/fix-jars/setaside/$run.jar \
    || echo "$run: set-aside build failed" >> $P
  rm -rf $T
done
for run in "$@"; do
  [[ -f $X/build/fix-jars/setaside/$run.jar ]] || continue
  mapfile -t KINDS < <(python3 - $X/build/structured-runs/$run/frozen/stage2/invariants.json <<'PY'
import json, sys
inv = [i for i in json.load(open(sys.argv[1])) if i.get('use') == 'correctness']
for e in sorted({i['entity'] for i in inv if i['type'] == 'unique'}):
    for k in ('shift-next', 'far-use', 'filter-next'): print(k, e)
if any(i['type'] in ('disorder', 'bounded_disorder') for i in inv):
    for k in ('boundary-slight', 'boundary-gross', 'boundary-wm-slight', 'boundary-wm-gross'): print(k, '-')
PY
)
  for ke in "${KINDS[@]}"; do read -r K E <<< "$ke"; echo "$(date -u +%H:%M) $run $K $E" >> $P; bash $F/fix_gate.sh $run $K $E $O/$run; done
done
echo "$(date -u +%H:%M) NEW-KINDS-DONE" >> $P
STRICT=1 bash $X/harness/sonnet/vm/sonnet_vm_faults.sh "$@" > $O/sonnet-faults.log 2>&1
echo "$(date -u +%H:%M) EVAL-DONE" >> $P; touch /tmp/eval-done
