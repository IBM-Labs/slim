#!/usr/bin/env bash
# Measures jobs on the 4-VM reference cluster the way the paper does (harness/nexmark-cluster/cluster.sh, unchanged):
# Nexmark's V2 procedure (warm-up to 150 M events, checkpoint, restore, measure 50 M), one interleaved block per query
# with stock Flink in the block, the metric the CPU of all TaskManager processes over the measured events.
# Run it from an agent machine (setup/agent-machine.sh: it has the Flink archive and the Nexmark builds cluster.sh ships).
#   scripts/measure.sh up GROUP                  install Flink 2.3.0, HDFS, Nexmark on the 4 VMs of build/machines/GROUP/ips
#   scripts/measure.sh calibrate GROUP           stock q0 and q20, compared with the paper's baseline (5% limit)
#   scripts/measure.sh block GROUP QUERY [DIR..] stock, job 1, job 2, job 2, job 1, stock (after a discarded warm-up);
#                                                DIRs default to jobs/nexmark/QUERY-1 jobs/nexmark/QUERY-2; prints the gains
#   scripts/measure.sh down GROUP                stop Flink and HDFS (terminate the VMs: setup/aws-launch.sh down GROUP)
# env: BS_VM_KEY (the ssh private key of the cluster VMs; default ~/.ssh/bench-aws)
set -euo pipefail
if [[ ${1:-} == -h || ${1:-} == --help || $# -lt 2 ]]; then sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//'; exit 0; fi
R=$(cd "$(dirname "$0")/.." && pwd); C=$R/harness/nexmark-cluster/cluster.sh; cmd=$1; G=$2; O=$R/build/nexmark-cluster/$G
# the cluster's addresses: private ones when this machine is in the same VPC (setup/aws-launch.sh writes both)
mkdir -p $O; [[ -s $O/ips ]] || cp $R/build/machines/$G/ips-private $O/ips 2>/dev/null || cp $R/build/machines/$G/ips $O/ips
SSHO=(-o BatchMode=yes -o UserKnownHostsFile=$O/known_hosts -o StrictHostKeyChecking=accept-new -i ${BS_VM_KEY:-$HOME/.ssh/bench-aws})
gains() {  # the medians of a block's runs (the exact CPU of each run's summary.json) and stock / job
  python3 - "$O/results" "$@" <<'PY'
import glob, json, statistics, sys
d, q, arms = sys.argv[1], sys.argv[2], sys.argv[3:]
def med(arm):
    v = [json.load(open(f)).get('exact', {}).get('cpu_s') for f in sorted(glob.glob(f'{d}/{arm}-{q}-*/summary.json'))]
    v = [x for x in v if x is not None]; return (statistics.median(v), len(v)) if v else (None, 0)
s, n = med('stock'); print(f'{q} stock: {s} CPU s ({n} runs)')
for a in arms:
    m, k = med(a); print(f'{q} {a}: {m} CPU s ({k} runs)' + (f', gain {s / m:.1f}x' if m and s else ''))
PY
}
case $cmd in
up) bash $C up $G ;;
calibrate)
  printf 'tmconf ref\nstock q0\nstock q20\n' > $O/queue-calibrate.txt
  bash $C queue $G $O/queue-calibrate.txt && python3 $R/harness/nexmark-cluster/calib_check.py $O/results ;;
block)
  Q=$3; shift 3; DIRS=("$@"); [[ ${#DIRS[@]} -gt 0 ]] || DIRS=($R/jobs/nexmark/$Q-1 $R/jobs/nexmark/$Q-2)
  W=$(mktemp -d); arms=(); i=0
  for d in "${DIRS[@]}"; do
    i=$((i + 1)); v=slim$i; T=$(mktemp -d); mkdir -p $T/results/agent-runs/$Q-$v; cp -r $d/src $T/results/agent-runs/$Q-$v/src
    ln -s $R/build $T/build; ln -s $R/scaffold $T/scaffold
    QUERIES=$Q SUFFIX=-$v VARIANT=$v bash $R/harness/nexmark-cluster/build_agent_jars.sh $T $W; rm -rf $T
    arms+=(agent-$v)
  done
  cp $W/agent-slim1-$Q.jar $W/agent-w-$Q.jar   # the discarded warm-up run
  rsync -a -e "ssh ${SSHO[*]}" $W/ ec2-user@$(sed -n 1p $O/ips):nx/agent-jars/; rm -rf $W
  { echo "tmconf ref"; echo "agent-w $Q"; echo "stock $Q"; for a in "${arms[@]}"; do echo "$a $Q"; done
    for ((k=${#arms[@]}-1; k>=0; k--)); do echo "${arms[$k]} $Q"; done; echo "stock $Q"; } > $O/queue-$Q.txt
  bash $C queue $G $O/queue-$Q.txt && gains $Q "${arms[@]}" ;;
down) bash $C down $G ;;
*) echo "unknown command $cmd (--help)"; exit 1 ;;
esac
