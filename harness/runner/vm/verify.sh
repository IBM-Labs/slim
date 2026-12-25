#!/usr/bin/env bash
# full gate, and 3 x 10-minute benchmarks on RocksDB. usage: verify.sh QUERY AGENT_RUN_DIR [--gate-only]
set -uo pipefail
q=$1; R=$2
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming
source $X/harness/runner/vm/env.sh
V=$R/verify; mkdir -p $V
cd $X/harness/runner
jar=$R/work/final.jar
if [[ ! -f $jar ]]; then
  echo "NO final.jar" | tee $V/summary.txt; exit 1
fi
cp $jar $V/final.jar
python3 ./fixedclasses.py check $V/final.jar --src $R/work/src --scaffold ${BS_SCAFFOLD:-$X/scaffold} > $V/plumbing.txt 2>&1
./codescan.py $R/work/src --allow-file Plumbing.java OwnedState.java --fixed-sources ${BS_SCAFFOLD:-$X/scaffold} > $V/codescan.txt 2>&1
if ! grep -q '^PLUMBING OK' $V/plumbing.txt; then
  { cat $V/plumbing.txt; head -1 $V/codescan.txt; echo "GATE FAIL: PLUMBING MODIFIED (gate not run)"; } | tee $V/summary.txt; exit 1
fi
flock /var/tmp/exp2-run.lock timeout 2400 ./run.py gate $q $V/final.jar --label verify-$(basename $R) > $V/gate.log 2>&1
[[ "${3:-}" == "--gate-only" ]] && n=0 || n=1
for i in $(seq 1 $n); do
  flock /var/tmp/exp2-run.lock timeout 900 ./run.py bench $q $V/final.jar --minutes 10 --backend rocksdb --label agent-$q-r$i > $V/bench-$i.log 2>&1
done
{ cat $V/plumbing.txt; head -1 $V/codescan.txt; grep -E "GATE|: (PASS|FAIL)" $V/gate.log; grep -h "result:" $V/bench-*.log | cut -c1-300; } | tee $V/summary.txt
