#!/usr/bin/env bash
# One SLIM pipeline run on this agent machine, then the job's set-aside probes, as the reported runs did.
# The pipeline (harness/structured/orchestrate.sh through run_queue.sh, unchanged): five stages, each a Claude Code session
# as user exp1agent and each checked; the acceptance test (replay, rescales, pause tests, also on the midnight-crossing
# stream); the code scan; the single-machine speed check. Then probe_job.sh PROBE_REPS times on the result: a WRONG in
# any repetition means the job would go back to Stage 5 (a safety round: harness/probe/safety_round.sh).
# usage: scripts/run-query.sh QUERY ATTEMPT [--no-probes]     e.g. scripts/run-query.sh q20 1
# env: PROBE_REPS (3), SKIP_FAULTS (1: the fault batch is separate, harness/structured/faults.sh)
# Needs setup/agent-machine.sh, setup/model-env.sh and setup/gate-data.sh (with QUERY). About 1-5 h and $1-16 of model use.
set -euo pipefail
if [[ ${1:-} == -h || ${1:-} == --help || $# -lt 2 ]]; then sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'; exit 0; fi
Q=$1; A=$2; X=/home/ec2-user/agent-vm/workspace/bespoke-streaming
[[ -s $X/build/refs/ref-$Q-nexmark-dev2-p24.json ]] || { echo "no exact answer for $Q: setup/generate-data.sh $Q"; exit 1; }
[[ -r ~/.exp2-agent-env ]] || { echo "no model access: setup/model-env.sh"; exit 1; }
QS="$Q:$A" SKIP_FAULTS=${SKIP_FAULTS-1} bash $X/harness/structured/run_queue.sh
R=$(ls -td $X/build/structured-runs/$Q-* | head -1)
echo "run: $R"; tail -3 $R/stage.log 2>/dev/null || true
grep -q 'GATE PASS' $R/gate-full.log 2>/dev/null || { echo "no job passed the acceptance test (see $R)"; exit 1; }
[[ ${3:-} == --no-probes ]] && exit 0
for rep in $(seq ${PROBE_REPS:-3}); do
  bash $X/harness/probe/probe_job.sh $Q $R/work-final/src $R/frozen $R/probes-$rep > $R/probes-$rep.log 2>&1 || true
  echo "probes, repetition $rep: $(tail -1 $R/probes-$rep/summary.txt)"
  grep -q PROBES-FAILED $R/probes-$rep/summary.txt && { echo "a probe failed: $R/probes-$rep/feedback.md"; exit 2; }
done
echo "job: $R/work-final/src (jar: $R/work-final/final.jar)"
