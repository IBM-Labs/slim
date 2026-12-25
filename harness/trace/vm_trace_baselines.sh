#!/usr/bin/env bash
set -uo pipefail
X=/home/ec2-user/agent-vm/workspace/bespoke-streaming; source $X/harness/runner/vm/env.sh; cd $X/harness/runner
O=$X/results/trace-baselines; mkdir -p $O
for q in ${QS:-t1 t2 t3}; do
  flock /var/tmp/exp2-run.lock timeout 5400 ./run.py bench $q stock --events 220000000 --minutes 75 --label trace-stock > $O/stock-$q.log 2>&1
  d=$(grep -o '"run_dir": "[^"]*"' $O/stock-$q.log | tail -1 | cut -d'"' -f4)
  m=$([[ -n "$d" ]] && ./nexmark_metric.py "$d")
  echo "$m" > $O/stock-$q.metric
  python3 - "$q" "$m" > $O/baseline-$q.md <<'PY'
import json, sys
q, m = sys.argv[1], sys.argv[2]
try: d = json.loads(m)
except Exception: d = {}
print(f"# Stock Flink on this benchmark ({q})\n")
print("Measured with exactly the benchmark `exp2-bench --nexmark` uses: the trace's replay topic (trace-bench) read at")
print("full speed, parallelism 4, exactly-once checkpoints every 10 s, 32 GB TaskManager; the first 150 M events are")
print("warm-up, the next 50 M are measured. One run.\n")
print("| Cores | Time (s) | Cores x Time (CPU s) |\n|---|---|---|")
print(f"| {d.get('cores', 'n/a')} | {d.get('measured_s', 'n/a')} | {d.get('cores_x_time', 'n/a')} |")
if d.get("status") not in (None, "FINISHED"): print(f"\nThe run did not finish the 200 M events: {d.get('status')} {d.get('note', '')}")
PY
  echo "$q $(date -u +%H:%M) $m" >> $O/progress.txt
done
echo ALLDONE >> $O/progress.txt
