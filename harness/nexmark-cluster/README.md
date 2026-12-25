# Nexmark reference cluster on 4 bench VMs

Runs Nexmark V2 exactly as its own guide (GUIDE_V2.md at nexmark commit 6b3646c) and config_v2.yaml
prescribe, on 4 x m7i.4xlarge (16 vCPU, 64 GB, EBS):

- Flink 2.3.0 standalone cluster: JobManager on worker 0; 8 TaskManagers, 2 per VM, 1 slot each,
  8 GB each; parallelism 8 (config_v2.yaml).
- State backend `forst` (as config_v2.yaml ships), incremental exactly-once checkpoints every 30 s,
  checkpoints on HDFS (NameNode on worker 0, one DataNode per VM; the guide requires a DFS).
- mini-batch 2 s / 50 K, split distinct aggregation (config_v2.yaml).
- Nexmark's own runner (`nexmark/bin/run_query.sh oa QUERY`, V2): warm-up to 150 M events, checkpoint,
  cancel, restore, measure 50 M events. Agent jobs go through `JarQueryRunnerV2` (in the Nexmark checkout at
  `opt/nexmark-v2ref`), which copies that procedure and submits a JAR instead of SQL.

Deviations from the reference, all identical for both arms and stated in the paper (Appendix A):
- EBS instead of local SSD; HDFS DataNodes on the 4 Flink workers instead of 4 separate nodes.
- Nexmark's metric reporter: delay 0 s and interval 1 s (instead of 10 s / 5 s), so fast jobs are observed.
- Checkpoints are retained on cancellation (the restore from the warm-up checkpoint needs it).
- Nexmark's REST client releases its connection after each cancel (it leaked one per call).
- The sink: Flink's `blackhole` is replaced by `readall`, a discarding sink that first reads every
  field of every row (so lazy row views cannot skip work); used by stock and agent jobs alike. q10 keeps its file sink.
- q23.sql: `A.dateTime` is quoted (`A.`dateTime``), as in the other queries; unquoted it does not parse on Flink 2.3.
- Agent jobs are submitted with a copy of the Flink client without the Nexmark jar (its old commons-cli breaks `flink run`).
- q13 is excluded: its processing-time lookup join on a file table does not run on Flink 2.3 as distributed.
- io.tmp.dirs, rpc addresses and hostnames, and the JVM --add-opens needed by Java 17.

Measurement: besides Nexmark's own Cores and Time, every run records the exact Cores x Time: the cumulative CPU
of all 8 TaskManager processes (`tm_cpu.sh`, from /proc) at the start and end of the measured job, over Flink's own
job time. It agrees with Nexmark's reporter within 2-9% where both measure, and it is what the paper reports.

## Files

- `cluster.sh`: the pod-side driver.
  - `cluster.sh up GROUP [HOURS]`: start 4 VMs (bench-vm up), install, configure, start HDFS and Flink.
  - `cluster.sh run GROUP ARM Q [WARMUP]`: one run; ARM is `stock`, `agent` or an agent variant `agent-V` (jar
    `build/v2/jars/agent-V-Q.jar`); WARMUP overrides the 150 M warm-up. The run directory is copied back at once.
  - `cluster.sh queue GROUP FILE`: run `ARM Q [WARMUP]` lines from FILE in order (`#` lines are comments; a comment
    must start the line).
  - `cluster.sh fetch GROUP`, `cluster.sh down GROUP`.
- `vm_setup.sh` (install, keygen, authorize, start), `vm_run.sh` (one run on VM 0: cleanup, runner, CPU probe,
  watchdog, summary.json), `tm_cpu.sh` (TaskManager CPU seconds on one VM).
- `build_agent_jars.sh`: rebuilds agent jobs against the V2 Plumbing (`QUERIES`, `SUFFIX`, `VARIANT` select a subset
  and a variant name).
- `analysis/compare_checksums.py`: compares the output checksums of the measured runs (below).

## Output checksums

- The readall sink (`harness/readall-sink`, rebuild `build/v2/readall-sink.jar` from it before `cluster.sh up`) records
  every run's output: row count and an order-independent multiset hash, as the sink observes it (stock SQL: the
  changelog's final table, +I/+U add, -U/-D subtract; agent jobs: as the gate compares, append queries every row,
  upsert queries (run.py's UPSERT_KEYS) the last row per key, from per-subtask (key hash, row hash) logs). Count and
  hash are sink writer state (40 bytes per subtask), so the V2 procedure's warm-up, checkpoint, cancel and restore
  count every row once. `vm_run.sh` collects the summaries after the measured job (outside the timed window),
  combines them (`exp2.readall.Checksums`) into `checksum.json` and `summary.json`'s `output`.
- Two hashes. `hash` (every run): every value in full, strings by length and first and last byte (upsert keys by every byte). `full_hash` (untimed runs only: `check-stock`, or `CHECK_FULL=1`): every byte of
  every string too. Hashing a freshly encoded string's bytes costs 10-30% of the sink's per-row work on Nexmark's bid
  rows, too much for the stateless queries' timed runs; the fast hash costs a few multiply-adds per row
  (`harness/readall-sink/test/run_tests.sh`, BENCH=1: ReadAllBench).
- Deterministic events. Nexmark's generator is not reproducible (wall-clock base time; unseeded random draws per
  split and per TaskManager JVM), so checksums of two runs only compare on a deterministic generator:
  `deterministic/build_nexmark_deterministic.sh` builds `build/v2/nexmark-flink-deterministic.tgz` (base time from
  `-Dnexmark.base.time`, every event's draws from `SplittableRandom(seed ^ eventId * golden)`; unchanged when unset;
  `DeterminismCheck.java` checks it), and `DETERMINISTIC=1 cluster.sh up GROUP` stages it with the seed and base time
  in every JVM's options (NEXMARK_SEED, default 1; NEXMARK_BASE_TIME_MS, default 2026-11-02 00:00 UTC). Each run
  records `determinism`.
- Reference: `cluster.sh run GROUP check-stock Q` (an untimed stock run, same runner, sink and procedure, full hash).
  Compare: `analysis/compare_checksums.py build/nexmark-cluster/*/results`
  (per query: each SLIM run vs the check-stock run: equal, DIFFERS, or not comparable).
