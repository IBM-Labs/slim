#!/usr/bin/env bash
# The gate data of an agent machine, as the runs had it: the 24-partition gate stream and its midnight-crossing copy in
# Kafka, the 4 M-event fault base, the exact answers of the given queries, and stock Flink through the acceptance test
# on each. It runs harness/invab/vm/invab_vm_setup.sh, the agent machines' data setup, which checks every input
# against the runs' pinned checksums and writes results/invab/setup-check.txt.
# setup/generate-data.sh calls it with SLIM_DATA=generated and DATA_DIR set to the generated data (docs/DATA.md).
# Needs: setup/agent-machine.sh, setup/model-env.sh, and DATA_DIR with gate-nexmark-dev2-p24.jsonl.zst.part00 and
# faultbase-4m.jsonl.zst.part00 (setup/data-MANIFEST.sha256 lists their SHA-256).
# usage: DATA_DIR=DIR setup/gate-data.sh [QUERY ...]      (default: all 22 Nexmark queries; ~1 h; q20 alone ~10 min)
# SLIM_DATA=generated: DATA_DIR is setup/generate-data.sh's output; the checks then use its MANIFEST.sha256 and pins/
# instead of the runs' (setup/data-MANIFEST.sha256, setup/pins/). Default SLIM_DATA=pinned: the runs' files.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); source "$HERE/versions.sh"; X=$SLIM_REPO; ST=~/stage
[[ -n ${DATA_DIR:-} ]] || { echo "set DATA_DIR (docs/DATA.md)"; exit 1; }
mkdir -p $ST
for f in gate-nexmark-dev2-p24.jsonl.zst.part00 faultbase-4m.jsonl.zst.part00; do
  [[ -f $ST/$f ]] || ln -f "$DATA_DIR/$f" $ST/$f 2>/dev/null || cp "$DATA_DIR/$f" $ST/$f
done
if [[ ${SLIM_DATA:-pinned} == generated ]]; then
  cp "$DATA_DIR/MANIFEST.sha256" $ST/MANIFEST.sha256
  export SLIM_PINS=$DATA_DIR/pins SLIM_FAULTBASE_BYTES=$(cat "$DATA_DIR/faultbase.bytes")
  for f in gate-nexmark-dev2-p24.jsonl.zst.part00 faultbase-4m.jsonl.zst.part00; do cmp -s "$DATA_DIR/$f" $ST/$f || cp "$DATA_DIR/$f" $ST/$f; done
else
  cp "$HERE/data-MANIFEST.sha256" $ST/MANIFEST.sha256
fi
(cd $ST && grep -E '  (gate-nexmark-dev2-p24|faultbase-4m)\.jsonl\.zst\.part00$' MANIFEST.sha256 | sha256sum -c) || exit 1
[[ -r ~/.exp2-agent-env ]] || { echo "run setup/model-env.sh first"; exit 1; }
Q=${*:-q0 q1 q2 q3 q4 q5 q7 q8 q9 q10 q11 q12 q14 q15 q16 q17 q18 q19 q20 q21 q22 q23}
SLIM_REF_MODEL=$(bash -c '. ~/.exp2-agent-env; echo $ANTHROPIC_DEFAULT_OPUS_MODEL') bash $X/harness/invab/vm/invab_vm_setup.sh "$Q"
grep -q SETUP-DONE $X/results/invab/setup-check.txt && echo "GATE-DATA-READY (checks: results/invab/setup-check.txt)"
