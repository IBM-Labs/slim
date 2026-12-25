#!/usr/bin/env bash
# usage: build_scaffold.sh OUTDIR [CONF CSV STREAM.jsonl]   (env: FLINK_HOME, NEXMARK_GEN_JAR, M2 offline repo)
set -euo pipefail
O=$(mkdir -p $1 && readlink -f $1); CONF=${2:-}; CSV=${3:-}; STREAM=${4:-}
T=$(dirname $(readlink -f $0)); Y=$(dirname $T); S=$Y/scaffold
FLINK=${FLINK_HOME:-$Y/../../build/flink-ysb}; GEN=${NEXMARK_GEN_JAR:-$Y/../../build/nexmark-gen.jar}
mk() {
  local d=$O/$1; shift; rm -rf $d; mkdir -p $d/src/main/java/exp2/candidate
  sed "s|\${project.basedir}/../../build/nexmark-gen.jar|$GEN|" $S/common/pom.xml > $d/pom.xml
  cp $S/agent-env/Plumbing.java $S/common/src/main/java/exp2/candidate/Rows.java "$@" $d/src/main/java/exp2/candidate/
  (cd $d && mvn -q -B -o package > build.log 2>&1) && echo "$(basename $d): BUILD OK ($(ls $d/target/candidate.jar))" || { echo "$(basename $d): BUILD FAILED"; tail -30 $d/build.log; exit 1; }
}
mk y0 $S/y0/src/main/java/exp2/candidate/*.java
mk y1 $S/y1/src/main/java/exp2/candidate/*.java
rm -rf $O/check; mkdir -p $O/check/target/classes $O/check/gen
python3 $T/plain/gen_compiled.py $Y/structured/lib/campaigns.csv $O/check/gen/CompiledA.java
javac -nowarn -d $O/check/target/classes -cp "$FLINK/lib/*" $S/agent-env/Plumbing.java $S/common/src/main/java/exp2/candidate/Rows.java \
  $S/y1/src/main/java/exp2/candidate/Y1Job.java $T/plain/*.java $O/check/gen/CompiledA.java $T/PlumbingCheck.java 2> $O/check/javac.log && echo "check classes: BUILD OK" \
  || { cat $O/check/javac.log; exit 1; }
cmp -s $S/agent-env/Plumbing.java $S/common/src/main/java/exp2/candidate/Plumbing.java && echo "Plumbing: agent-env = common" || { echo "Plumbing copies differ"; exit 1; }
CP="$O/check/target/classes:$FLINK/lib/*"
D=$(mktemp -d); python3 $Y/ysbgen.py stream 0 1 1 > $D/one.jsonl
if [[ -n $CONF ]]; then
  java -cp "$CP" exp2.candidate.PlumbingCheck $D/one.jsonl $CONF $CSV
  if [[ -n $STREAM ]]; then
    mkdir -p $D/parts; awk -F'\t' -v d=$D/parts '{print $2 > (d "/part-" $1 ".json")}' $STREAM
    python3 $Y/tests/py_reference_ysb.py y1 $STREAM $CSV $O/ref-y1.json $O/ref-y1-rows.jsonl
    for mode in runtime compiled; do
      java -Xmx4g -cp "$CP" exp2.candidate.LocalY1Check $D/parts $CONF $O/local-y1-$mode.jsonl $([[ $mode == compiled ]] && echo --compiled) 2> $O/local-y1-$mode.log | tail -1
      python3 - $O/local-y1-$mode.jsonl $O/ref-y1-rows.jsonl $mode <<'PY'
import json, sys
c = lambda f: sorted(json.dumps(json.loads(l), sort_keys=True) for l in open(f) if l.strip())
a, b = c(sys.argv[1]), c(sys.argv[2])
print(f"LOCAL-Y1 {sys.argv[3]} vs pure Python: {len(a)} / {len(b)} rows, {'EQUAL' if a == b else 'DIFFER'}")
PY
    done
  fi
else
  java -cp "$CP" exp2.candidate.PlumbingCheck $D/one.jsonl
fi
rm -rf $D
