# Flink 2.3.0 API notes (exp2)

Facts checked against Flink 2.3.0, flink-connector-kafka 5.0.0-2.2 and flink-connector-jdbc 4.1.0-2.2 on this setup.

## Keys, key groups, routing

- `Plumbing.env()` fixes max parallelism at 128, so there are 128 key groups, and rescaling
  moves whole key groups between subtasks.
- After `keyBy(selector)`, a record with key `k` goes to key group
  `KeyGroupRangeAssignment.assignToKeyGroup(k, 128)` (murmur hash of `k.hashCode()`), and that key
  group is owned by subtask
  `KeyGroupRangeAssignment.computeOperatorIndexForKeyGroup(128, parallelism, keyGroup)`.
- A subtask's own range: `KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(128,
  parallelism, subtaskIndex)`. Inside an operator, parallelism and index come from
  `getRuntimeContext().getTaskInfo()`.
- Any key type works for `keyBy` (for example `Long`, `Integer`, a `Tuple`), as long as its
  `hashCode` is deterministic across JVMs (no `Object.hashCode`, no enums).

## Operators

- `KeyedProcessFunction` with managed state and timers is the easy path (see the starting code).
- For full control, implement `AbstractStreamOperator<OUT> implements OneInputStreamOperator<IN,
  OUT>` and apply it with `keyedStream.transform(name, outTypeInfo, operator)`.
  - Records: `processElement(StreamRecord<IN>)`; emit with `output.collect(new StreamRecord<>(x))`.
  - `implements BoundedOneInput` gives `endInput()` when the bounded input ends.
  - Watermarks: override `processWatermark(Watermark)` (call `super` to forward it). The final
    watermark at end of input is `Long.MAX_VALUE`.
  - Processing-time callbacks: `getProcessingTimeService().registerTimer(ts, cb)`. Callbacks run on
    the task thread, never concurrently with `processElement` or `snapshotState`.
  - `getRuntimeContext().getState(...)` etc. give managed keyed state for the current key.
- Your own heap structures are checkpointed through `OwnedState` (fixed; see its Javadoc and
  `examples/OwnedStateCounter.java`): mark every changed entry, write it in the `Codec`, call
  `snapshot()` in `snapshotState`. Only changed entries are written (into managed `MapState`);
  restore hands back the entries of the subtask's key groups at any parallelism. Raw keyed or
  operator state and operator (list, union, broadcast) state are not allowed (code scan).
  Non-numeric keys: long codes from `st.code(s)` (its checkpointed dictionary) or a pure function
  of the key, never a dictionary of your own on the heap (the restore and rescale tests catch it).

## Gotchas observed on this setup

- **Bounded Kafka source after a rescale:** restored from a savepoint at a different parallelism,
  the bounded Kafka source reads to its stopping offsets but does not signal end of input. No
  final watermark and no `endInput()` arrive. The gate handles this: once the input has been
  fully read and two more checkpoints have completed, it cancels the job and checks the committed
  output. So **pending results must be emitted periodically**, not only at end of input, and
  must be committed by a checkpoint.
- **End-of-input timers:** results emitted from an event-time timer at `Long.MAX_VALUE` carry that
  timestamp. `Plumbing.sink` already restamps rows, so this is handled.
- **Lambdas returning generic types** need `.returns(...)`; Flink's type extraction can't infer
  them.
- **Flink tuples cannot hold null fields.** Use a sentinel value or a nullable POJO/RowData.
- **Output is committed per checkpoint:** the Kafka sink is transactional. Rows become visible
  when the checkpoint after them completes, and at end of input.
- **Event time and ordering:** the event stream is in event-time order, and its topics were written round-robin from
  it, so every partition is in event-time order. In the benchmark each source subtask reads one partition; in the gate
  each subtask reads several of the 24 partitions, which interleave arbitrarily, and the watermark is per partition.
- **The campaigns table:** `Plumbing.campaigns(a)` opens one JDBC connection to the database named in the job's
  arguments `a` (`--campaigns-conf`, set by the harness) and reads the whole table (1 query). Pass `a` (a serializable
  map) to the operator that needs the table and call it in `open()` (each parallel instance reads it once); it is
  static during a run. It is not checkpointed state: it is the table, read again after every restore.
- **RocksDB:** every managed-state access (de)serializes and goes through RocksDB. Keyed state in
  your own structures lives on the JVM heap; `OwnedState` writes the entries changed since the
  last checkpoint into the state backend at the checkpoint, synchronously on the task thread
  (one appended segment per key group; the helper merges a key group's segments into a new base
  now and then).
- `TIMESTAMP(3)` values (`RowData.getTimestamp(i, 3)`) carry no time zone. Their epoch
  milliseconds encode the wall-clock date-time.
