#!/usr/bin/env bash
# usage: regate.sh RUN      (RUN = build/structured-runs/ directory name)   -> RUN/regate/{final.jar,classes.txt,gate-full.log}
set -uo pipefail
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; run=$1; R=$X/build/structured-runs/$run; q=${run%%-*}; O=$R/regate
[[ -f $R/DONE && ! -f $R/STOPPED && -f $R/work-final/final.jar ]] || { echo "$run: no finished job"; exit 1; }
rm -rf $O; mkdir -p $O/build
cp $R/work-final/pom.xml $O/build/; cp -r $R/work-final/src $O/build/
H=$X/scaffold/common/src/main/java/exp2/candidate/OwnedState.java
cmp -s $H $O/build/src/main/java/exp2/candidate/OwnedState.java && echo "$run: OwnedState.java already the shipped one" > $O/classes.txt
cp $H $O/build/src/main/java/exp2/candidate/OwnedState.java
(cd $O/build && mvn -q -B -o package -DskipTests > $O/build.log 2>&1) || { echo "$run: build failed ($O/build.log)"; exit 1; }
cp $O/build/target/candidate.jar $O/final.jar
classes() { python3 - "$1" <<'PY'
import hashlib, sys, zipfile
z = zipfile.ZipFile(sys.argv[1])
for n in sorted(z.namelist()):
    if n.endswith(".class"): print(hashlib.sha256(z.read(n)).hexdigest(), n)
PY
}
diff <(classes $R/work-final/final.jar) <(classes $O/final.jar) | grep '^[<>]' | grep -v 'exp2/candidate/OwnedState' > $O/other-diff.txt
if [[ -s $O/other-diff.txt ]]; then echo "classes other than OwnedState DIFFER (other-diff.txt)" >> $O/classes.txt
else echo "only OwnedState's classes differ from final.jar" >> $O/classes.txt; fi
STATELESS=" q0 q1 q2 q10 q14 q21 q22 "
FULL_TESTS=replay,rescale,rescale-4-8,rescale-8-3; [[ $STATELESS != *" $q "* ]] && FULL_TESTS=$FULL_TESTS,pause,restore-pause
mkdir -p $O/verify-job/work; cp -r $O/build/src $O/verify-job/work/; cp $O/final.jar $O/verify-job/work/
BS_TM_SLOTS=8 $X/harness/runner/vm/verify.sh $q $O/verify-job --gate-only > $O/verify.log 2>&1; echo "verify.sh exit $?" >> $O/classes.txt
(cd $X/harness/runner && source vm/env.sh && export BS_TM_SLOTS=8 && \
 timeout 7200 ./run.py gate $q $O/final.jar --tests $FULL_TESTS --drain-end --label regate-$q) > $O/gate-full.log 2>&1
echo "$run regate: $(cat $O/classes.txt | tr '\n' ' ') $(grep -o 'GATE [A-Z]*' $O/gate-full.log | tail -1)" | tee -a $X/results/regate.txt
