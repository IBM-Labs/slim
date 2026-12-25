# Task: make the state of Nexmark __QUERY__ fast on Apache Flink

You are given a working Flink job for one streaming query, Nexmark __QUERY__ (`__QUERY__.sql`).
It is correct, and like stock Flink it slows down sharply as its state grows past memory.
Your job is to **redesign how it stores and updates its state**, so that it processes as much
input as possible within a fixed time budget while staying correct under Flink's checkpoints,
failure recovery and rescaling.

## What you start with (`~/work/`)

A Maven project that builds `target/candidate.jar` (`mvn -q package`). It already passes the
correctness gate.

- `Plumbing.java`: **fixed. Do not modify.** It provides the full Nexmark event stream
  (persons, auctions, bids) via `Plumbing.events`, and takes result rows via `Plumbing.sink`.
  - The correctness gate feeds it from a Kafka topic with Flink's JSON decoding, and writes
    results to Kafka with exactly-once transactions.
  - The benchmark feeds it from Nexmark's own in-Flink generator and discards the results, as
    the Nexmark suite does.
  - Both produce the same row layout. Your code must not depend on which one is in use.
- `OwnedState.java`: **fixed. Do not modify.** The way to checkpoint state your operators keep in
  their own heap structures: you mark each entry you change, and at a checkpoint it writes only the
  changed entries into Flink-managed keyed state (incremental checkpoints) and restores them at any
  parallelism. Its Javadoc has the rules and a complete example.
- `__JOB__.java` (and `Rows.java`, a helper): the starting implementation. It uses Flink-managed
  keyed state. **This is the part you change**, freely: operators, keys, state, data structures,
  the number of stages.
- `__QUERY__.sql`, `__QUERY__-plan.txt`: the query and the plan stock Flink compiles it to.
- `examples/`: a small operator that keeps its own in-memory structures and checkpoints them
  through `OwnedState`.
  It is an API example only.
- `NOTES.md`: Flink API facts and quirks of this setup.
- **`CONTEXT.md`: read this first.** It covers how Nexmark generates the data (id density,
  hot keys, auction lifetimes, ordering), stock Flink's numbers and profile on this setup, the
  ingest ceiling, patterns that worked in earlier runs, pitfalls that cost earlier agents their
  time, how to profile, and the **opportunities** checklist (section 6) your design and report
  must go through.
- `DATA_PROFILE.txt`: a profile of the gate topic (uniqueness, density, join fan-out, skew,
  event-time relations, value ranges), made by `profile_data.py`, which you may run and extend.

**Data.** Standard Nexmark mix (persons:auctions:bids = 1:3:46), event-time rate 100 K events/s.
- Correctness gate: the 5 M-event Kafka topic `nexmark-dev` (Kafka at `localhost:9092`). You may
  read it. Do not write to or modify existing topics.
- Benchmark: Nexmark's generator, as many events as the job can process in the time budget. The
  state grows with the input; stock Flink slows down sharply once it no longer fits in memory.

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
   output schema and key of the starting job. Keep the main class `exp2.candidate.__JOB__`.
2. All state the job needs must be in Flink-managed keyed state or in heap structures snapshotted
   through `OwnedState` (no raw keyed or raw operator state, no operator list, union or broadcast
   state; `OwnedState.java` unchanged), so that restoring from a checkpoint or savepoint, at the same or a different
   parallelism, gives exactly the same output. No side files, external stores, static mutable
   fields, or state outside Flink's checkpoints.
3. Do not override parallelism, checkpointing or the state backend in code.
4. The output must match the query's semantics exactly. Upsert queries: the last value per key
   is checked. Append-only queries: the multiset of rows is checked.
5. You may add libraries if you bundle them in the jar (the pom shades compile-scope
   dependencies).

## Tools

- `exp2-gate JAR [--quick]`: the correctness gate, on `nexmark-dev`.
  - **replay:** parallelism 4, with the output compared to the exact answer.
  - **rescale:** stop with a savepoint half-way, resume at parallelism 2, compare the output.
  - `--quick` runs replay only.
  - Every test runs twice: on the gate topic, and on the same records with every timestamp moved
    by a few hours, so that the stream crosses a midnight (reported as `day-replay`,
    `day-rescale`, ...): the calendar date changes mid-stream; nothing else differs. The day
    tests run only once every gate-topic test has passed.
  - Each test takes about a minute for a fast job, so a gate takes about twice as long as its
    tests on one stream. A candidate counts only if the full gate prints `GATE PASS`.
- `exp2-bench JAR [--minutes N] [--profile S]`: runs the job for N minutes (at most 10) on
  Nexmark's generator and prints the result as JSON. It includes `events` (events processed),
  `events_per_s_last_60s` / `_last_120s`, the per-minute curve `curve_t_events_rate`, and the
  checkpoint sizes and durations. With `--profile S` it also CPU-profiles the TaskManager over the
  last S seconds (at most 120) and prints the path of a readable report.
- Each gate or benchmark starts its own private Flink cluster and tears it down afterwards. There
  is no shared cluster to use. Runs are serialized: if one is already in progress, yours waits.

After you finish, your code is also scanned for raw or operator state (rule 2) and for state kept outside Flink: files, sockets,
environment, threads, and static mutable fields.

## Numbers to beat

`BASELINE.md` has stock Flink's numbers on this exact benchmark (10-minute runs).

## Time and budget

You have **45 minutes** of wall-clock time and a small, fixed dollar budget. Plan for it:

1. Read `CONTEXT.md` and `DATA_PROFILE.txt`. Profile the starting job (`exp2-bench
   target/candidate.jar --minutes 3 --profile 60`). Go through the opportunities in
   `CONTEXT.md` section 6 for this query, and design from what the data and the profile show.
2. Get a version through the full gate as early as you can.
3. Benchmark it with `exp2-bench JAR --minutes 3` (each run costs about 3.5 minutes of your
   45). The final comparison uses 10-minute runs, so a design that only wins in the first few
   minutes, before state outgrows memory, is not what we want.
4. **Stop by minute 42** and leave:
   - `~/work/final.jar`: your best version that passed the full gate;
   - `~/work/REPORT.md`: what you built and why, the state layout, the gate result of the final
     version, the benchmark number of each version you measured, and the "Opportunities"
     section described in `CONTEXT.md` section 6.

Check the time with `date`. Your start time is in `~/work/START`.
