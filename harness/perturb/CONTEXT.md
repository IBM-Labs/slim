# Context: what is known before you start

Everything below was measured or read from source on this exact setup. Use it; don't re-derive it.

## 1. The data

Nexmark's schema and event mix (person : auction : bid = 1 : 3 : 46), from a generator whose distribution is not
described here. What is known about the data is what you can measure: `DATA_PROFILE.txt` (in `~/work/`) is the output
of a profiler run over the whole gate topic, and `profile_data.py` is the profiler. The same generator, with the same
settings, feeds the benchmark. Do not assume any property of ids, timestamps, key popularity or auction lifetimes that
you have not measured; measure on the gate topic and on the recorded streams, and treat every measured property as one
that can fail on the benchmark's much longer stream.
- **Parallel generators:** the stream is made by parallel generator instances (splits), one per source subtask; the
  gate topic was written round-robin from 4 splits, so each Kafka partition mixes all splits.
- No watermarks are generated, except the final one at end of input.

## 2. Stock Flink on this setup

- **Throughput:** see `BASELINE.md`. RocksDB at 10 minutes: q4 99 M, q9 35 M, q16 78 M,
  q17 849 M, q20 56 M and q23 22 M events.
- **Ingest ceiling** (Nexmark generator feeding a filter that drops everything, on the same
  4 cores): about 7.4 M events/s, so about 4.4 billion events in 10 minutes. Generating and
  decoding is never the limit here; state and the work per record are.
- **What hurts stock Flink as state grows** (profiled on q4, RocksDB, after the slowdown):
  - About 99% of operator-thread time was one RocksDB point lookup per incoming record: the
    join's "add record" path reads the record's current count before writing it back.
  - The lookups missed the block cache; the CPU went to decompressing and searching blocks
    inside RocksDB, not to waiting for the disk.
  - Throughput degrades steadily for as long as state keeps growing. q9 goes from 106 K events/s
    in minute 1 to 40 K events/s in minute 10.
- **ForSt** (Flink 2.0's disaggregated backend) is no faster than RocksDB on any of these queries.

## 3. What earlier runs found

- **A plain DataStream translation is already much faster than the SQL plan.**
  - The starting job you are given for q9 (one keyed operator, Flink-managed state on RocksDB)
    processed 259 M events in 10 minutes, against 35 M for stock SQL.
  - Its state reached 10.9 GB with 11 s checkpoints, and it was still slowing down: 500 K/s in
    minute 1, 409 K/s in minute 4.
  - So the bar is set by your starting job, not by stock SQL. Profile it first.
- **Patterns that worked in an earlier experiment** (q15, a distinct-count query), reaching
  2× over stock and 89% of the ingest ceiling:
  - A **pre-filter before the shuffle**, chained to the source: drop records that cannot change
    any result. There, an id/rank already seen by this subtask was dropped, which cut 60 M
    records to a few hundred thousand. It needs no checkpointed state if pending output is
    flushed in `prepareSnapshotPreBarrier`.
  - **Typed state on the heap** (snapshotted through `OwnedState`): primitive arrays and open-addressing maps, instead of
    managed state with serializers.
  - **Dense-id layouts:** byte or long arrays indexed by `id >> k`, with a fallback hash map for
    ids outside the range. That cut checkpointed state 17×.
  - **Object reuse** (`env.getConfig().enableObjectReuse()`) removed a deep copy per record
    between chained operators. Safe if no operator keeps a reference to an input record.
- **Patterns proposed but not yet validated** (the q9 agent in an earlier run): a compact heap
  table per auction (start, expiry, best price and time) that decides losing bids without touching
  RocksDB, with the full auction row kept in RocksDB and read only when a bid wins.
- **Pitfalls that cost earlier agents their time:**
  - Mixing `OwnedState` and managed keyed state in the same operator is allowed (see
    `examples/`), but test the **rescale** gate early: it is where layout and key-group bugs show
    up.
  - Mark every change of an `OwnedState` entry (`changed`); an unmarked change is lost on restore.
  - Results held in an operator and not yet emitted must be in checkpointed state, or be flushed
    in `prepareSnapshotPreBarrier`.

## 4. Where state can go, and what it costs

- **Heap budget:** the TaskManager has about 15 GB of JVM heap for task code across 4 slots.
  State you keep on the heap (your own structures) must fit in that over a
  10-minute run, about 3–4 billion events at full speed. Keep only what can still affect results.
- **Heap structures through `OwnedState`** are checkpointed incrementally: at each checkpoint, the
  entries changed since the previous one, as one appended segment per key group (synchronously on
  the task thread), so the cost follows the churn, not the state size. Raw keyed state, which
  wrote everything at every checkpoint, is not allowed.
- **Managed state on RocksDB** is checkpointed incrementally, but every access serializes,
  deserializes and goes through RocksDB.
- **Expired data:** semantics are exact. You may drop state only when you can prove it can never
  affect any future output, or when the job still produces the exact answer if a record arrives
  that you assumed could not (see section 6). Order across splits and partitions is not bounded.

## 5. How to find out where time goes

`exp2-bench JAR --minutes M --profile S` CPU-profiles the TaskManager over the last S seconds
(at most 120) of the run, and prints the path of a report (`PROFILE: ...profile.txt`). The report
shows:
- CPU per thread group;
- the top self frames (where the CPU actually is);
- inclusive time in your code;
- inclusive time in state access and serialization;
- the top 25 stacks.

Profile the starting job before you design, and profile your design before you tune.

To profile the data yourself, `profile_data.py` (in `~/work/`) is the profiler that produced
`DATA_PROFILE.txt`. It reads the topic with Kafka's console consumer; extend it for questions
it does not answer.

## 6. Opportunities: what this running query reveals

Stock Flink planned this query from its SQL and schema alone, before any data arrived. You have
the data, the running job's profile, and the machine. That knowledge is what lets a bespoke job
beat a generic one. Go through each category below, check it against `DATA_PROFILE.txt`, the
starting job's CPU profile and the query, and decide whether it can change your design.

| Category | Questions to answer for this query | What it can change |
|---|---|---|
| Invariants of the data | Which keys are unique? Does a join record match at most one partner? Are ids dense? Does a key stop mattering after some point (window closed, auction expired)? | what is stored at all; when state can be dropped or compacted; dense-array layouts |
| Distribution | Which keys are hot, and for how long? How many distinct keys, and how fast do they grow? Value ranges? | pre-aggregation before the shuffle; small hot table vs. large cold store; compact encodings |
| State behavior | Which state is read after it is written, and how often? Which state dominates size and checkpoints? | what stays on the heap, what goes to RocksDB, what is not kept |
| Output | What does the query emit per input record? Upsert by key: which intermediate updates can be coalesced? | emission frequency; buffering until `prepareSnapshotPreBarrier` |
| Hardware | Where does CPU go (profile)? Is it state access, serialization, the shuffle, or your own code? Memory budget? | heap vs. RocksDB; object reuse; fewer stages |

**Relying on an observed fact.** A fact seen in the data may not hold for every record: the
benchmark runs about 1000 times longer than the gate topic. Two kinds of use:
- **Performance-only:** if the fact fails, the job only gets slower. Examples: a hot-key cache,
  sizing a table, a dense array with a hash-map fallback for ids outside its range. Use these
  freely.
- **Correctness-dependent:** if the fact fails, the output is wrong. Example: dropping an
  auction after its window closes, if a qualifying bid can still arrive later in processing
  order. Use such a fact only with a check that detects the exception and a path that still gives
  the exact answer. For example, keep a compact summary instead of nothing, or keep the rare
  exceptions in RocksDB. Say in REPORT.md which facts your output depends on and what your job
  does when one fails.

**REPORT.md must have a section "Opportunities"**, with one line per category in the table
above. Each line says what you found in the data or profile, whether your design uses it, and
why or why not.
