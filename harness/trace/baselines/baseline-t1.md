# Stock Flink on this benchmark (t1)

Measured with exactly the benchmark `exp2-bench --nexmark` uses: the trace's replay topic (trace-bench) read at
full speed, parallelism 4, exactly-once checkpoints every 10 s, 32 GB TaskManager, RocksDB, on an m7i.4xlarge like this
machine; the first 150 M events are warm-up, the next 50 M are measured. One run.

| Cores | Time (s) | Cores x Time (CPU s) |
|---|---|---|
| 4.6 | 1351.0 | 6216.1 |
<!-- source: v6.1's stock baseline run, results/trace-nx22/trace-baselines (1111 run, FINISHED); the same stock SQL and replay as v7.1 (harness/trace/V71-RUNBOOK.md) -->
