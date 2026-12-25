#!/usr/bin/env bash
set -euo pipefail
d=$(dirname "$(readlink -f "$0")"); r=$d/../../runner/vm
sudo install -o root -g root -m 755 $r/exp2-gate $r/exp2-bench /usr/local/bin/
sudo install -o root -g root -m 755 $d/exp2-gate-runner /usr/local/bin/exp2-gate-runner
