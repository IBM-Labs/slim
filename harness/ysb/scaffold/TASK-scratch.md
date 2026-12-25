# Task: write a fast, bespoke Flink job for the Yahoo Streaming Benchmark query __QUERY__

You are given one streaming query, __QUERY__ (`__QUERY__.sql`), over the Yahoo Streaming Benchmark's ad events, and a skeleton Flink job
with its fixed input and output. **Write the job**: operators, keys, state and data structures,
specific to this query and this data, so that it computes exactly what the SQL computes, stays
correct under Flink's checkpoints, failure recovery and rescaling, and spends as little CPU as
possible per event once its state has grown. Stock Flink SQL is the baseline to beat.

## What you start with (`~/work/`)

A Maven project that builds `target/candidate.jar` (`mvn -q package`). **It does not contain a
working job yet: you write the whole job.**

- `Plumbing.java`: **fixed. Do not modify.** It provides the full event stream (ad events) via
  `Plumbing.events`, takes result rows via `Plumbing.sink`, and reads the campaigns table (ad -> campaign, in
  PostgreSQL on this machine, as the stock job's lookup join reads it) via `Plumbing.campaigns(a)`, from the database
  the harness names in the job's arguments `a`.
  - The correctness gate feeds it from a Kafka topic with Flink's JSON decoding, and writes
    results to Kafka with exactly-once transactions.
  - The benchmark feeds it from a Kafka topic holding the benchmark's stream, and discards the results.
  - Both produce the same row layout. Your code must not depend on which one is in use.
- `OwnedState.java`: **fixed. Do not modify.** The way to checkpoint state your operators keep in
  their own heap structures: you mark each entry you change, and at a checkpoint it writes only the
  changed entries into Flink-managed keyed state (incremental checkpoints) and restores them at any
  parallelism. Its Javadoc has the rules and a complete example.
- `__JOB__.java` (and `Rows.java`, a helper): a skeleton with the output schema (`OUT`) and key
  (`KEY`) that the correctness gate checks, and no implementation. **This is the part you write**:
  operators, keys, state, data structures, the number of stages.
- `__QUERY__.sql`, `__QUERY__-plan.txt`: the query and the plan stock Flink compiles it to. Your
  job must produce exactly the rows the SQL produces.
- `examples/`: a small operator that keeps its own in-memory structures and checkpoints them
  through `OwnedState`.
  It is an API example only.
- `NOTES.md`: Flink API facts and quirks of this setup.
- **`CONTEXT.md`: read this first.** It covers what is known about the data (only what can be
  measured), the setup, patterns that worked in earlier runs, pitfalls, how to
  profile, and the **opportunities** checklist (section 6) your design and report must go through.
- `DATA_PROFILE.txt`: a profile of the data (uniqueness, density, join fan-out, skew, event-time
  relations, value ranges), made by `profile_data.py`, which you may run and extend.

**Event time.** Queries with event-time windows (`TUMBLE`, `HOP`, `SESSION`, `GROUP BY ...
window_start`) follow the SQL's watermark: `event_time - 4 s`, per source subtask, so a window closes
once every subtask has seen an event 4 s past its end. The event stream is in event-time order and its topics were
written round-robin from it, so each partition is in event-time order and no event is late. `Plumbing.events`
carries that watermark (see its Javadoc); match the SQL's results, including for windows that are
still open at end of input (Flink closes them with the final watermark). `PROCTIME()` queries
group by processing time: their output depends on timing, so the gate checks only that the job
runs and does not lose input (see `NOTES.md`).

**Data.** The Yahoo Streaming Benchmark's ad events (`user_id`, `page_id`, `ad_id`, `ad_type`, `event_type`,
`event_time` in epoch milliseconds, `ip_address`), and its campaigns table (`ad_id`, `campaign_id`) in PostgreSQL,
read with `Plumbing.campaigns(a)`; static during a run. The table is external data: the gate and the benchmark run
with their own campaigns table (other ad and campaign ids), not the one of the recorded streams you are given, so a
job must read it at run time.
- Correctness gate: the first 5 M events, in the Kafka topic `ysb-dev-p24` (24 partitions, Kafka at
  `localhost:9092`). You may read it. Do not write to or modify existing topics.
- Benchmark: the topic `ysb-bench` (4 partitions), 220 M events of the same stream.

## The environment the benchmark measures

- One TaskManager with 4 slots on 4 physical cores and **32 GB process memory**. That's Nexmark's
  own Flink 2.x sizing, 8 GB per core.
- **Checkpoints:** exactly-once, every 10 s.
- **Managed memory:** about 12 GB (Flink's default 40%), used by RocksDB.
- **Benchmark state backend:** RocksDB. You may use Flink-managed state (which then lives in
  RocksDB), your own structures on the JVM heap snapshotted through `OwnedState`, or both.
- **Memory limits:** a heap of about 15 GB is available to task code. The process is
  memory-capped: going over the cap kills it.

## Rules

1. Keep `Plumbing.java` unchanged, and keep using `Plumbing.events` and `Plumbing.sink` with the
   output schema (`OUT`) and key (`KEY`) of the skeleton. Keep the main class `exp2.candidate.__JOB__`.
2. All state the job needs must be in Flink-managed keyed state or in heap structures snapshotted
   through `OwnedState` (no raw keyed or raw operator state, no operator list, union or broadcast
   state; `OwnedState.java` unchanged), so that restoring from a checkpoint or savepoint, at the same or a different
   parallelism, gives exactly the same output. No side files, external stores, static mutable
   fields, or state outside Flink's checkpoints. The one exception is the campaigns table: read it with
   `Plumbing.campaigns(a)` where it is needed at run time (for example in an operator's `open()`).
3. Do not override parallelism, checkpointing or the state backend in code.
4. The output must match the query's semantics exactly. Upsert queries: the last value per key
   is checked. Append-only queries: the multiset of rows is checked.
5. You may add libraries if you bundle them in the jar (the pom shades compile-scope
   dependencies).

## Tools

- `exp2-gate JAR [--quick]`: the correctness gate, on `ysb-dev-p24`.
  - **replay:** parallelism 4, with the output compared to the exact answer.
  - **rescale:** stop with a savepoint half-way, resume at parallelism 2, compare the output (the
    orchestrator's full gate also restores 4->8 and 8->3, drains every restore at the end of the input, and
    runs two pause tests: the input stops for 60 s mid-stream, once right after a restore).
  - `--quick` runs replay only.
  - Each test takes about a minute for a fast job. A candidate counts only if the full gate
    prints `GATE PASS`.
- `exp2-bench JAR [--minutes N] [--profile S]`: runs the job for N minutes (at most 10) on
  the benchmark topic and prints the result as JSON. It includes `events` (events processed),
  `events_per_s_last_60s` / `_last_120s`, the per-minute curve `curve_t_events_rate`, and the
  checkpoint sizes and durations. With `--profile S` it also CPU-profiles the TaskManager over the
  last S seconds (at most 120) and prints the path of a readable report.
- Each gate or benchmark starts its own private Flink cluster and tears it down afterwards. There
  is no shared cluster to use. Runs are serialized: if one is already in progress, yours waits.

After you finish, your code is also scanned for raw or operator state (rule 2) and for state kept outside Flink: files, sockets,
environment, threads, and static mutable fields.

## How your job is measured, and the number to beat

The metric of the Nexmark suite, on this benchmark's stream: 200 M events from empty state, read at full speed; the
first 150 M are warm-up, and the measured part is the next 50 M. The result is **Cores x Time**: the CPU-seconds the
TaskManager spends on those 50 M events. Lower is better. `BASELINE.md` has stock Flink's Cores,
Time and Cores x Time for this query on this machine.

`exp2-bench JAR --nexmark` runs exactly this measurement and prints `cores`, `measured_s` and
`cores_x_time` (a fast job takes a few minutes; it stops after 45 minutes if the job is slower).
Use shorter `exp2-bench JAR --minutes N` runs while you iterate.

## Time and budget

You have **45 minutes** of wall-clock time and a small, fixed dollar budget. Plan for it:

1. Read `CONTEXT.md` and `DATA_PROFILE.txt` and the query. Write a straightforward, correct
   version first and get it through the full gate as early as you can.
2. Profile it (`exp2-bench target/candidate.jar --minutes 3 --profile 60`), go through the
   opportunities in `CONTEXT.md` section 6 for this query, and design from what the data and the
   profile show.
3. Measure each version you intend to keep with `exp2-bench JAR --nexmark` (Cores x Time), and
   pass the full gate before you keep it. Runs are serialized and count against your time.
4. **Stop by minute 42** and leave:
   - `~/work/final.jar`: your best version that passed the full gate;
   - `~/work/REPORT.md`: what you built and why, the state layout, the gate result of the final
     version, the Cores x Time of each version you measured, and the "Opportunities"
     section described in `CONTEXT.md` section 6.

Check the time with `date`. Your start time is in `~/work/START`.
