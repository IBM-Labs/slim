# Latency at commit and the shortest sustainable checkpoint interval

Measures, on the reference cluster (`harness/nexmark-cluster`), the latency of results at commit through an
exactly-once Kafka sink read with `read_committed`, and the shortest checkpoint interval each arm sustains. Arms: stock
Flink and SLIM's jobs (`agent-slim1s`, `agent-slim2s`), on q9, q16 and q20 at a fixed rate (`commit/commit_lib.py`,
`RATES`). The paper's Table 7.

- `commit/`: the read-committed consumer (`consumer/`), the driver library (`commit_lib.py`, `commit_run.py`), tests.
- `measure_commit.sh GROUP QUERY [smoke|status]`: sets up the cluster, runs the plan for one query (latency at 30 s,
  the interval probes, the final runs) and writes `commit-report-QUERY.{txt,json}`;
  `commit_lib.py report DIR... --json OUT.json` combines them.

Results: `results/latency/`, groups `cl2`, `cl4` in `results/runs/`.
