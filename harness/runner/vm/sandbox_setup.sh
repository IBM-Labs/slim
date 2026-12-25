#!/usr/bin/env bash
# usage: sandbox_setup.sh
set -euo pipefail
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; O=/home/ec2-user/agent-vm/workspace/opt
id exp1agent > /dev/null 2>&1 || sudo useradd -m -s /bin/bash exp1agent
sudo chmod 700 /home/exp1agent
sudo mkdir -p /opt/exp1/bin /opt/exp2/lib /opt/exp2/gate /var/tmp/exp1-drop /var/log/exp1 /var/tmp/exp2-profiles
CLAUDE_BIN=${CLAUDE_BIN:-/home/ec2-user/agent-vm/package/claude/claude}
[[ -x $CLAUDE_BIN ]] || CLAUDE_BIN=$(command -v claude || true)
[[ -n $CLAUDE_BIN ]] || { echo "no Claude Code binary: set CLAUDE_BIN or install Claude Code (header)"; exit 1; }
sudo install -m 755 "$(readlink -f "$CLAUDE_BIN")" /opt/exp1/bin/claude
[[ -d /opt/exp1/kafka_2.13-4.4.0 ]] || sudo cp -r $O/kafka_2.13-4.4.0 /opt/exp1/
sudo install -m 644 $X/build/nexmark-gen.jar /opt/exp2/lib/nexmark-gen.jar
T=$(mktemp -d); mkdir -p $T/src/main/java/exp2/candidate
sed "s|\${project.basedir}/../../build/nexmark-gen.jar|/opt/exp2/lib/nexmark-gen.jar|" $X/scaffold/common/pom.xml > $T/pom.xml
cp $X/scaffold/agent-env/Plumbing.java $X/scaffold/common/src/main/java/exp2/candidate/OwnedState.java $T/src/main/java/exp2/candidate/
(cd $T && mvn -q -B package -DskipTests > $T/build.log 2>&1) || { tail -20 $T/build.log; exit 1; }
python3 $X/harness/runner/fixedclasses.py pin $T/target/candidate.jar | sudo tee /opt/exp2/gate/fixed-classes.sha256 > /dev/null
rm -rf $T
sudo chown exp1agent: /var/tmp/exp1-drop /var/log/exp1; sudo chmod 755 /var/tmp/exp1-drop /var/log/exp1
sudo chown ec2-user: /var/tmp/exp2-profiles; sudo chmod 755 /var/tmp/exp2-profiles
echo 'exp1agent ALL=(ec2-user) NOPASSWD: /usr/local/bin/exp2-gate-runner' | sudo tee /etc/sudoers.d/exp1agent > /dev/null
sudo chmod 440 /etc/sudoers.d/exp1agent && sudo visudo -cf /etc/sudoers.d/exp1agent
bash $X/harness/runner/vm/install.sh
if [[ -n ${ANTHROPIC_BASE_URL:-} && -n ${ANTHROPIC_AUTH_TOKEN:-} ]]; then
( umask 077; { echo "export ANTHROPIC_BASE_URL=$ANTHROPIC_BASE_URL"; echo "export ANTHROPIC_AUTH_TOKEN=$ANTHROPIC_AUTH_TOKEN"
  echo "export ANTHROPIC_DEFAULT_OPUS_MODEL=${ANTHROPIC_DEFAULT_OPUS_MODEL:-}"; } > ~/.exp2-agent-env )
else echo "ANTHROPIC_BASE_URL/ANTHROPIC_AUTH_TOKEN unset: ~/.exp2-agent-env not written (no agent runs from this machine)"; fi
echo sandbox-ready
