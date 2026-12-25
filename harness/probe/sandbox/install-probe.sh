#!/usr/bin/env bash
set -euo pipefail
P=$HOME/agent-vm/workspace/bespoke-streaming/harness/probe
sudo install -o root -g root -m 755 $P/sandbox/exp2-probe /usr/local/bin/exp2-probe
sudo install -o root -g root -m 755 $P/sandbox/exp2-probe-runner /usr/local/bin/exp2-probe-runner
f=/etc/sudoers.d/92-exp2agent
sudo grep -q exp2-probe-runner $f || echo 'exp1agent ALL=(ec2-user) NOPASSWD: /usr/local/bin/exp2-probe-runner' | sudo tee -a $f > /dev/null
sudo visudo -c -q && echo sudoers-ok
cd $HOME/agent-vm/workspace/bespoke-streaming/harness/runner && ORACLE_TOPICS=nexmark-dev2 bash make_refs.sh q15 > /tmp/refs-q15.log 2>&1; ls ../../build/refs | grep q15
