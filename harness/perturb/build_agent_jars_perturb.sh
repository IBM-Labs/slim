#!/usr/bin/env bash
# Agent code (everything but Plumbing.java) is copied unchanged. usage: build_agent_jars.sh REPO OUTDIR
set -euo pipefail
R=$1; O=$2; mkdir -p $O
declare -A RUN=([q4]=q4-v2 [q9]=q9-v2 [q16]=q16-v2 [q20]=q20-v2 [q23]=q23-v2)
for q in ${QUERIES:-q0 q1 q2 q3 q4 q5 q7 q8 q9 q10 q11 q12 q13 q14 q15 q16 q17 q18 q19 q20 q21 q22 q23}; do
  if [[ -n "${SUFFIX:-}" ]]; then d=$R/results/agent-runs/$q$SUFFIX; else d=$R/results/agent-runs/${RUN[$q]:-$q}; fi
  [[ -d $d/src ]] || { echo "$q: no source"; continue; }
  T=$(mktemp -d); mkdir -p $T/src/main/java/exp2/candidate
  sed -e "s|\${project.basedir}/../../build/nexmark-gen.jar|$R/build/perturb/nexmark-flink.jar|" $R/scaffold/common/pom.xml > $T/pom.xml
  python3 - "$T/pom.xml" "$R/build/v2/readall-sink.jar" <<'PY'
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
  cp -r $d/src/main/java/exp2/candidate/. $T/src/main/java/exp2/candidate/
  cp $R/scaffold/common/src/main/java/exp2/candidate/Plumbing.java $T/src/main/java/exp2/candidate/Plumbing.java
  cp $R/scaffold/common/src/main/java/exp2/candidate/OwnedState.java $T/src/main/java/exp2/candidate/OwnedState.java
  if (cd $T && mvn -q -B -o -Dmaven.repo.local=${M2:-$HOME/.m2/repository} package > $T/build.log 2>&1); then cp $T/target/candidate.jar $O/agent${VARIANT:+-$VARIANT}-$q.jar; echo "$q: ok"
  else echo "$q: BUILD FAILED"; grep -E "ERROR|error:" $T/build.log | head -8; fi
  [[ -f $O/agent${VARIANT:+-$VARIANT}-$q.jar ]] && rm -rf $T || echo "kept $T"
done
