#!/usr/bin/env bash
# usage: sonnet_vm_faults.sh RUN...      (RUN = build/structured-runs/ directory name, e.g. q20-1127-2140)
set -uo pipefail
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; GL=$X/harness/invab; S=$X/harness/structured; FB=$X/build/faultbase-4m.jsonl
P=$X/results/sonnet/post-progress.txt; mkdir -p $X/results/sonnet/faults
until { [[ ! -f $X/build/progress.txt ]] || grep -q ALLDONE $X/build/progress.txt; } && ! pgrep -f 'harness/structured/[r]un_queue.sh' > /dev/null; do sleep 60; done
exec 9> /var/tmp/sonnet-post.lock; flock 9
classes() { python3 - "$1" <<'PY'
import hashlib, sys, zipfile
z = zipfile.ZipFile(sys.argv[1])
for n in sorted(z.namelist()):
    if n.endswith(".class"): print(hashlib.sha256(z.read(n)).hexdigest(), n)
PY
}
build() {
  (cd $1 && mvn -q -B -o package -DskipTests > build.log 2>&1) && ls $1/target/candidate.jar 2>/dev/null
}
for run in "$@"; do
  R=$X/build/structured-runs/$run; q=${run%%-*}; O=$X/results/sonnet/faults/$run
  if [[ ! -f $R/DONE || -f $R/STOPPED || ! -f $R/work-final/final.jar ]]; then echo "$run: no finished job; skipped $(date -u +%H:%M)" >> $P; continue; fi
  rm -rf $O; mkdir -p $O; echo "$run faults start $(date -u +%H:%M)" >> $P
  T=$(mktemp -d); mkdir -p $T/results/agent-runs; ln -s $R/work-final $T/results/agent-runs/$run
  sed "s|^X = Path('/REPO')|X = Path('$T')|" $GL/dropmode/make_dropmode.py > $T/make_dropmode.py
  grep -q "^X = Path('$T')" $T/make_dropmode.py || { echo "$run: make_dropmode.py path not set" >> $P; continue; }
  python3 $T/make_dropmode.py $T/drop $run > $O/patch.txt 2>&1 || { echo "$run: make_dropmode.py failed (patch.txt)" >> $P; continue; }
  python3 $X/harness/invab/dropmode/dropmode_helper.py $T/drop/$run >> $O/patch.txt 2>&1 || { echo "$run: dropmode_helper.py failed (patch.txt)" >> $P; continue; }
  (cd $T && diff -ru results/agent-runs/$run/src/main/java/exp2/candidate drop/$run/src/main/java/exp2/candidate) > $O/guard-sites.diff
  echo "guard sites rewritten: $(grep -c 'GuardDrop.report' $O/guard-sites.diff) (read guard-sites.diff)" >> $O/patch.txt
  for v in drop orig; do
    mkdir -p $T/build-$v; cp $R/work-final/pom.xml $T/build-$v/
    [[ $v == drop ]] && cp -r $T/drop/$run/src $T/build-$v/ || cp -r $R/work-final/src $T/build-$v/
  done
  dj=$(build $T/build-drop); oj=$(build $T/build-orig)
  [[ -n $dj ]] && cp $dj $O/drop.jar || { cp $T/build-drop/build.log $O/drop-build.log; echo "$run: drop-mode build failed (drop-build.log)" >> $P; continue; }
  if [[ -n $oj ]] && cmp -s <(classes $oj) <(classes $R/work-final/final.jar); then echo "source rebuilt: classes identical to final.jar" > $O/rebuild.txt
  else echo "source rebuilt: classes DIFFER from final.jar (or the build failed): the set-aside verdicts are not this job's" > $O/rebuild.txt; fi
  DEV=$FB bash $GL/dropmode/violation_gate_drop.sh $q $O/drop.jar $R/frozen $O/setaside > $O/setaside.out 2>&1
  echo "$run set-aside done $(date -u +%H:%M) $(grep -o 'verdict: [a-zA-Z-]*' $O/setaside/violations.txt | sort | uniq -c | tr '\n' ' ')$(cat $O/rebuild.txt | grep -o DIFFER)" >> $P
  if [[ -n ${STRICT:-} ]]; then
    DEV=$FB bash $S/checks/violation_gate.sh $q $R/work-final/final.jar $R/frozen $O/strict > $O/strict.out 2>&1
    echo "$run strict done $(date -u +%H:%M) $(grep -o 'verdict: [a-zA-Z]*' $O/strict/violations.txt | sort | uniq -c | tr '\n' ' ')" >> $P
  fi
  rm -rf $T
done
echo "FAULTS-ALLDONE $(date -u +%H:%M)" >> $P
