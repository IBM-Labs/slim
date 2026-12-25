## Your stage: 4, representation

Read stages 1-3. Write `~/work/stage4/model.json`:
- `"classes"`: the live-state balance of your design, in the format of `lib/state_model.predict`: per class of
  retained item, its rate per input record, lifetime in records (null for forever) and bytes per item. Measure the
  rates and lifetimes on the streams; derive bytes from your layout.
  A finite lifetime claims that the job **retires** the item: give it a `"retired_by"` field naming the Stage-2
  invariant that makes retiring exact, and that invariant must be a correctness invariant (it then needs a guard in
  Stage 5). If the job keeps an item forever, its lifetime is `null`, and the state grows linearly with the stream.
  Under `bounded_disorder`, an item whose key can no longer change the output once the watermark passes a time the
  query fixes (windows, a time-range predicate, keep-last by event time) retires at that watermark. When
  `bounded_disorder` holds and a class would otherwise grow linearly, retiring it is the main lever on state
  (live-state balance); not using it needs a reason in `NOTES.md`.
- `"witnesses"`: per stateful operator, a witness table (`lib/state_model.check_witnesses`) for the per-key classes
  your summary distinguishes: a short prefix per class and, for each pair of classes, a continuation that makes their
  continued outputs differ. It certifies that no exact implementation can store fewer bits per key.
- `"layout"`: the physical representation (heap structures snapshotted through the fixed `OwnedState` helper, or
  Flink-managed keyed state; dense arrays with fallbacks for ids outside their range), where each class of the
  balance lives, and for heap structures their `OwnedState` entries (`(part, id)` and value; tiny entries grouped
  into pages; codes for non-numeric keys from `OwnedState.code` or a pure function of the key). Raw keyed state and
  operator state are not allowed.

The deployment: one TaskManager of 32 GB with 4 slots (about 15 GB of heap for task code), parallelism 4, RocksDB,
exactly-once checkpoints every 10 s, on one m7i.4xlarge; the benchmark's stream read from Kafka (4 partitions),
200 M events (150 M warm-up + 50 M measured) of its 220 M; the campaigns table read from PostgreSQL on the same machine. Keep the predicted state and the heap working set well inside that.

In `NOTES.md`: the predicted state at 150 M events against stock Flink's (in `BASELINE.md`), and the lower bound.
**Check:** every witness pair is distinguished by the reference; the prediction is reported, and compared later with
the state the job checkpoints in the benchmark.
