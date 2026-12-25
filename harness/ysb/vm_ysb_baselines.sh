#!/usr/bin/env bash
set -uo pipefail
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; source $X/harness/runner/vm/env.sh; source $X/harness/ysb/vm/ysb-env.sh
cd $X/harness/runner; O=$BS_BASELINE_DIR; mkdir -p $O
N=$(cat $BS_YSB_DIR/bench.count)
for q in ${QS:-y1}; do
  flock /var/tmp/exp2-run.lock timeout 5400 ./run.py bench $q stock --events $N --minutes 75 --label ysb-stock > $O/stock-$q.log 2>&1
  d=$(grep -o '"run_dir": "[^"]*"' $O/stock-$q.log | tail -1 | cut -d'"' -f4)
  m=$([[ -n "$d" ]] && ./nexmark_metric.py "$d")
  echo "$m" > $O/stock-$q.metric
  python3 - "$q" "$m" > $O/baseline-$q.md <<'PY'
import json, sys
q, m = sys.argv[1], sys.argv[2]
try: d = json.loads(m)
except Exception: d = {}
print(f"# Stock Flink on this benchmark ({q})\n")
print("Measured with exactly what `exp2-bench --nexmark` runs: the benchmark's topic (ysb-bench) read at full speed,")
print("parallelism 4, exactly-once checkpoints every 10 s, 32 GB TaskManager, RocksDB, the campaigns table read through")
print("the JDBC lookup join (full cache); the first 150 M events are warm-up, the next 50 M are measured. One run, on")
print("this machine.\n")
print("| Cores | Time (s) | Cores x Time (CPU s) |\n|---|---|---|")
print(f"| {d.get('cores', 'n/a')} | {d.get('measured_s', 'n/a')} | {d.get('cores_x_time', 'n/a')} |")
if d.get("status") not in (None, "FINISHED"): print(f"\nThe run did not finish the 200 M events: {d.get('status')} {d.get('note', '')}")
PY
  echo "$q $(date -u +%H:%M) $m" >> $O/progress.txt
done
echo ALLDONE >> $O/progress.txt
