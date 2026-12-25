#!/usr/bin/env bash
set -euo pipefail
R=$(cd "$(dirname "$0")/../.." && pwd); q=$1; rung=$2; kind=$3; S=$R/results/ladders/$q/$rung/src/main/java/exp2/candidate; D=${DEPS:-$R/build}
[[ -d $S ]] || { echo "no $S"; exit 1; }
T=$(mktemp -d); mkdir -p $T/src/main/java/exp2/candidate; cp -r $S/. $T/src/main/java/exp2/candidate/
if [[ $kind == gate ]]; then
  O=$R/build/ladder/gate; mkdir -p $O
  sed -e "s|\${project.basedir}/../../build/nexmark-gen.jar|$D/nexmark-gen.jar|" $R/scaffold/common/pom.xml > $T/pom.xml
  cp $R/scaffold/agent-env/Plumbing.java $T/src/main/java/exp2/candidate/Plumbing.java; out=$O/$q-$rung.jar
else
  O=$R/build/ladder/cluster; mkdir -p $O
  sed -e "s|\${project.basedir}/../../build/nexmark-gen.jar|$D/v2/nexmark-flink.jar|" $R/scaffold/common/pom.xml > $T/pom.xml
  python3 - "$T/pom.xml" "$D/v2/readall-sink.jar" <<'PY'
import sys
p=sys.argv[1]; s=open(p).read()
dep=f"""    <dependency>
      <groupId>exp2</groupId>
      <artifactId>readall-sink</artifactId>
      <version>1.0</version>
      <scope>system</scope>
      <systemPath>{sys.argv[2]}</systemPath>
    </dependency>
  </dependencies>"""
s=s.replace("  </dependencies>", dep, 1); open(p,"w").write(s)
PY
  cp $R/scaffold/common/src/main/java/exp2/candidate/Plumbing.java $T/src/main/java/exp2/candidate/Plumbing.java; out=$O/agent-rung${rung#r}-$q.jar
fi
cp $R/scaffold/common/src/main/java/exp2/candidate/OwnedState.java $T/src/main/java/exp2/candidate/OwnedState.java
if (cd $T && mvn -q -B -o -Dmaven.repo.local=${M2:-$HOME/.m2/repository} package > $T/build.log 2>&1); then cp $T/target/candidate.jar $out; echo "built $out"; rm -rf $T
else echo "BUILD FAILED ($T/build.log)"; grep -E "ERROR|error:" $T/build.log | head -20; exit 1; fi
