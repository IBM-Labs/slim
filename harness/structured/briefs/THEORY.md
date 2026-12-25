# The theory behind the stages (short)

A continuous query maps every input prefix u to its output so far, out(u). A continuation w produces
Delta_u(w) = out(uw) - out(u) after u.

**Minimal state.** Prefixes u, v are distinguishable if some continuation gives Delta_u(w) != Delta_v(w). Any exact
implementation must be in different states after any two distinguishable prefixes; with P pairwise distinguishable
prefixes of the same length it needs log2 |P| bits. A Stage-4 witness table lists such prefixes, one per class, and
for each pair the continuation that tells them apart.

**Invariants.** An invariant I is a set of streams the data can produce (no auction id twice; no record behind
its split's watermark). Only continuations that stay in I matter, so fewer prefixes are distinguishable and less state is
needed: under unique auction ids, a bid whose auction has arrived can never matter again. A deployable job must also
detect the first record that leaves I (the guard); detection costs state too, cheap when ids are dense.

**Live-state balance.** In steady state the state is the sum over classes of retained items of
rate x lifetime x bytes (Little's law). An item kept forever makes state grow linearly with the stream. Invariants
pay off by shortening lifetimes (dropping what can no longer matter) or shrinking bytes per item.

**Summaries.** A summary is a monoid homomorphism sigma(uv) = sigma(u) (+) sigma(v); it is sufficient if equal
summaries imply indistinguishable prefixes. A homomorphism can be maintained per record and computed on batches before
the shuffle and merged afterwards (pre-aggregation). Partial summaries of one key arrive from different source subtasks
in arbitrary order, so the merge must be commutative on them (or the output defined only up to that order).

**Guarded specialization.** If every relied-on invariant is key-local and guarded, the job is exact on every stream:
until a key's first violation it uses the summary; at the violation it stops (here: fails with the guard's message)
rather than emit a wrong answer. Properties that only affect speed (density, skew) need no guard: a dense array with a
hash-map fallback is correct for any id.

**Bounded disorder.** Under the invariant `bounded_disorder` (delta = the watermark delay), no record is behind its split's
watermark, so for a query whose keys stop mattering at an event time the query itself fixes (windows, a BETWEEN on
time attributes, keep-last by event time), a key is dead once the watermark passes that time: dead and unseen keys are
indistinguishable, and only live state, rate x (closing delay + watermark lag), is needed. The guard costs one
timestamp per split, or a comparison with the operator's current watermark.

**Closing times from the data.** Where the query fixes no closing time, `referential_bound`, `clustered_arrival` and
`punctuation` give one, e_k, from a field the data carries or a constant the user supplies: a key is dead once the
watermark reaches e_k, and only live state is needed, as under bounded disorder.
Guard cost: the set of keys retired so far, since a record of a retired key must be told from the first record of a new
key: exact, never time-bounded or probabilistic (about log2(R/m) + 1.44 bits per key for m hashed ids in a range R, one
bit per id for dense ids), and free where the query itself makes a retired key's records irrelevant.
Which to guard: where the query fixes the closing time, bounded disorder retires keys with no guard state; a
closing-time invariant pays the retired-key set, which grows with the keys, not their records, so it pays off where a
key's state is much larger than its id.
