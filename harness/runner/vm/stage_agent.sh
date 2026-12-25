#!/usr/bin/env bash
# query SQL and plan, baseline numbers, data profile and profiler. usage: stage_agent.sh QUERY
set -euo pipefail
q=$1; Q=$(echo "$q" | sed 's/q/Q/')
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; S=${BS_SCAFFOLD:-$X/scaffold}
SQLD=${BS_SQL_DIR:-$X/harness/sql}
source $X/harness/runner/vm/env.sh
H=/home/exp1agent
sudo pkill -u exp1agent || true
sudo rm -rf $H/work $H/.claude $H/.claude.json /var/tmp/exp1-drop/* /var/tmp/exp2-cand.* /var/tmp/exp2-profiles/*
sudo find /tmp -maxdepth 1 -user exp1agent -exec rm -rf {} + 2>/dev/null || true
T=$(mktemp -d)
mkdir -p $T/src/main/java/exp2/candidate
sed 's|${project.basedir}/../../build/nexmark-gen.jar|/opt/exp2/lib/nexmark-gen.jar|' $S/common/pom.xml > $T/pom.xml
cp $S/common/src/main/java/exp2/candidate/*.java $S/$q/src/main/java/exp2/candidate/*.java $T/src/main/java/exp2/candidate/
OS=$X/scaffold/common/src/main/java/exp2/candidate/OwnedState.java
cp $OS $T/src/main/java/exp2/candidate/OwnedState.java
cp $S/agent-env/Plumbing.java $T/src/main/java/exp2/candidate/Plumbing.java
if [[ -n "${START_FROM:-}" ]]; then
  for f in $X/$START_FROM/src/main/java/exp2/candidate/*.java; do
    [[ $(basename $f) == Plumbing.java || $(basename $f) == OwnedState.java ]] || cp $f $T/src/main/java/exp2/candidate/
  done
fi
cp -r $S/examples $T/examples
mkdir -p $T/examples/src/main/java/exp2/candidate && cp $OS $T/examples/src/main/java/exp2/candidate/
if [[ -z "${START_FROM:-}" ]] && [[ -f $S/$q/src/main/java/exp2/candidate/${Q}Job.java ]] && grep -q "TODO: compute" $S/$q/src/main/java/exp2/candidate/${Q}Job.java; then
  brief=$S/TASK-scratch.md
else
  brief=$S/TASK.md
fi
sed "s/__QUERY__/$q/g; s/__JOB__/${Q}Job/g" $brief > $T/TASK.md
cp $S/NOTES.md $S/CONTEXT.md $T/
cp $SQLD/$q.sql $T/$q.sql
cp $S/$q/$q-plan.txt $T/$q-plan.txt
cp ${BS_BASELINE_DIR:-$X/scaffold/baselines}/baseline-$q.md $T/BASELINE.md
cp ${BS_DATA_PROFILE:-$X/scaffold/data-profile-nexmark-dev.txt} $T/DATA_PROFILE.txt
[[ $brief == $S/TASK-scratch.md ]] && sed -i "s/nexmark-dev\b/nexmark-dev2/" $T/DATA_PROFILE.txt
sed "s|default=os.environ.get(\"BS_KAFKA_HOME\", \"/opt/kafka_2.13-4.4.0\")|default=\"/opt/exp1/kafka_2.13-4.4.0\"|" ${BS_PROFILER:-$X/harness/runner/profile_data.py} > $T/profile_data.py
echo "$q" > $T/QUERY
[[ -n "${BRIEF_ADDENDUM:-}" ]] && { echo; cat "$BRIEF_ADDENDUM"; } >> $T/TASK.md
sudo mkdir -p $H/work && sudo cp -r $T/. $H/work/ && sudo chown -R exp1agent: $H/work
rm -rf $T
sudo -u exp1agent bash -c 'cd ~/work && mvn -q -B package 2>&1 | grep ERROR | head -3; ls target/candidate.jar'
