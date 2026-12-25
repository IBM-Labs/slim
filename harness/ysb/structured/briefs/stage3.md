## Your stage: 3, summaries

Read `stage1/` and `stage2/` (accepted invariants: those with `"holds": true` in `stage2/profile.json`). For every
stateful operator `OP` of `OPS`, write `~/work/stage3/summary_OP.py` in the format of `lib/summary.py`: `KEY`, `lift`,
`merge`, `identity`, `output`, the list `INVARIANTS` of the invariant names its sufficiency relies on, and
`dominated_mutations(history)`: edits of a history that your summary claims cannot change the output. Aim for the
smallest summary that is sufficient: keep exactly what the operator's future output can depend on under the accepted
invariants, and nothing else. The merge must be associative with an identity, and must not depend on the order in
which partial summaries from different source partitions arrive. Your `output` may call the Stage-1 `result` on a
reconstructed history if that is the clearest way to define it, but the summary itself must not keep what it claims
to drop.

The job will keep each summary on the heap and checkpoint it through the fixed `OwnedState` helper, which writes
only the entries changed since the last checkpoint (Stage 5); a summary whose per-record update touches few entries
also checkpoints cheaply. Keys that are not numbers get long codes from the helper's checkpointed dictionary
(`OwnedState.code`) or from a pure function of the key, never from a dictionary of the job's own.

In `NOTES.md`: per operator, what the summary keeps per key, why that is sufficient (the argument, with the
invariants it uses), and whether the merge is commutative and idempotent.
**Check:** the homomorphism laws, sufficiency on every key and on prefixes, split/merge, and your mutations, on
`data/dev.jsonl`, against the Stage-1 reference.
