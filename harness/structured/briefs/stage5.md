## Your stage: 5, guarded realization

Read stages 1-4. Write the Flink job in `~/work/src/main/java/exp2/candidate/` (the skeleton and its rules are in
`~/work/TASK.md`; `Plumbing.java` is fixed), implementing exactly the summaries of Stage 3 in the layout of Stage 4.
For every correctness invariant of Stage 2: a guard that detects its first violation, and on a violation the job must
not emit a wrong answer: throw `IllegalStateException("guard: <invariant name>: ...")` (exact or stop), unless you can
show the record provably cannot change the output. A `bounded_disorder` guard compares the record's event time with
the operator's current watermark; event-time windows need no guard (they drop late records as Flink's do). Every class of the Stage-4 balance with a finite lifetime must actually be retired
by the job (that is what the prediction assumes). Build `target/candidate.jar`, run `exp2-gate` until `GATE PASS`.

**Then optimize; this is the purpose of the stage, not an extra.** The goal is the lowest Cores x Time on
Nexmark's metric (`~/work/TASK.md`, "How your job is measured"); stock Flink's number is in `BASELINE.md`. Correctness
comes first, but a correct job built on generic rows and Flink-managed state on RocksDB is only the starting point.
Use your whole time budget:
1. Profile the first passing version (`exp2-bench JAR --minutes 3 --profile 60`) and find where CPU goes.
2. Apply the patterns that fit this query (`CONTEXT.md` sections 3 and 6): a pre-filter before the shuffle, chained to
   the source, that drops records the summary does not need (Stage 3 says which); projection to the few primitive
   fields the summary keeps; the Stage-4 layout on the heap (primitive arrays, open-addressing maps, dense-id arrays
   with a fallback), snapshotted through `OwnedState`, instead of managed state with serializers; object reuse. A buffer before the shuffle
   flushes on the watermark, a checkpoint barrier or a record count, never on processing time.
3. Measure each version you keep with `exp2-bench JAR --nexmark`, pass the full gate before keeping it, and keep
   the fastest passing version as `final.jar`.
The Stage-4 layout is part of the design, not a suggestion: implement it (dense arrays, open-addressing tables, heap
structures snapshotted through `OwnedState` as Stage 4 says), or say in REPORT.md, per class of the balance, why a measurement showed something
else to be faster. The orchestrator measures your final job itself on Nexmark's metric against the cost of a job that
only reads the source; if it is far above that, you get the measurement and a CPU profile back for another round.
Stop by your time limit with the best passing version. Leave `~/work/final.jar` and `~/work/REPORT.md` with the
Cores x Time of every version measured.

**State rule.** State your operators keep on the heap is checkpointed only through `OwnedState.java` (in
`src/main/java/exp2/candidate/`, fixed like `Plumbing.java`; its Javadoc has a complete example), so that checkpoints
write only what changed: create it in `initializeState` (`OwnedState.create(this, "name", codec)`, after allocating
your structures: it restores into them, at any parallelism); call `st.changed(part, id)` after every insert, update or
removal of an entry (`changedIn(keyGroup, part, id)` outside `processElement` and keyed timers); its `Codec` writes an
entry's current value (or returns false when it is gone) and reads it back on restore; `dropPart(part)` deletes a
whole part (a closed day); call `st.snapshot()` in `snapshotState`. Raw keyed or raw operator state and operator
(list, union, broadcast) state fail the code scan; Flink-managed keyed state and timers are allowed.
Codes for keys that are not numbers (names, strings) come from `OwnedState`'s dictionary (`st.code(s)`,
`st.string(code)`: checkpointed with its key group) or from a pure function of the key; no other dictionary of your
own on the heap, which a restore would lose. This rule is enforced by the acceptance test's restore and rescale tests,
not by the code scan.

Stages 1-4 are frozen: the orchestrator restores them after this stage, and a change to them fails the check. In
particular, an invariant's use (correctness or performance) is Stage 2's decision; if your job does not need a
correctness invariant, it still guards it (the guard costs one comparison) or stays exact when it is violated.
The orchestrator builds its own fault-injected streams from Stage 2's invariants, on a recorded stream of 4 M events:
for each correctness invariant a slight and a gross violation (an id repeated right after its first record and at the
end; a record 5 s and 24 s behind its partition's watermark), late records for event-time windows, and broken
density for each `dense_increasing` hint. On every stream your job must stop with that invariant's guard or still give
an admissible answer (for a late record reaching a window: counted or dropped). It also runs the full gate with every
restore drained at the end of the input, and two pause tests: the input stops for 60 s mid-stream, once also right
after a restore; under Flink's semantics a pause changes nothing.
For a closing-time template (`referential_bound`, `clustered_arrival`, `punctuation`), the two streams add a record of
a closed key, on time, once its partition's watermark is 1 s and 20 s past the key's closing time; its guard throws on
a record of a key whose closing time the operator's watermark has reached, told from a new key by the exact set of
retired keys of Stage 4's layout (`lib/invariants.py`).
**Check:** Stages 1-4 unchanged; the code scan (no processing time; the state rule); the full gate (replay, restores 4->2, 4->8, 8->3,
the pause tests), on the gate topic and on its copy that crosses a midnight; the orchestrator's fault-injected streams; the benchmark.
