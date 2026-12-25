#!/usr/bin/env bash
set -euo pipefail
d=$(dirname "$(readlink -f "$0")")
for f in exp2-gate exp2-bench exp2-gate-runner; do sudo install -o root -g root -m 755 "$d/$f" /usr/local/bin/$f; done
