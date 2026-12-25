## Your stage: 2, invariants

Read `stage1/`. Propose the invariants a bespoke design for this query could rely on, in the grammar of
`lib/invariants.py` (six templates: `unique`, `bounded_disorder`, `dense_increasing`, and the closing-time templates
`referential_bound`, `clustered_arrival`, `punctuation`), as
`~/work/stage2/invariants.json`: a list of objects, each with a unique `"name"`, the template's fields, and `"use"`:
`"correctness"` if an implementation that relies on it gives wrong output when it fails (it will be guarded: the job
stops on a violation), or `"performance"` if it only gets slower (no guard; the job stays exact when it fails).
On the ad events, `unique` and `dense_increasing` have no entity (an ad event has no id: users, pages and ads repeat),
so `bounded_disorder` is the only template that applies; an empty list is a valid answer.
`dense_increasing` is always performance-only; `bounded_disorder` has `"delta_ms": 4000`, the source's watermark delay
(fixed). In a query whose state is all in event-time windows (__QUERY__), the windows drop late records as Flink's
do, so a late record must not stop the job there: `bounded_disorder` can only be a performance invariant. Use the profiler (`stage_check.py 2`) to test them on both streams. A correctness invariant with any violation
is rejected; keep it only as performance.

The closing-time templates give each key a closing time e_k and say that no record of the key arrives once its
split's watermark has reached e_k: a child arrives within a bound after its parent (`referential_bound`), all records
of a key lie within a bound of its first (`clustered_arrival`), a record closes its key and nothing of the key follows
it (`punctuation`). A job may then retire the key once its operator's watermark reaches e_k, which the query alone may
not allow; its guard must catch a record of a retired key, so it remembers which keys it retired (the docstring says
how; that memory is state too). A bound is a record field the data carries (the profiler checks it; the trace's
records carry none besides their event time) or a constant the user supplied with the query, listed in
`~/work/data/USER.json` (no such file: none were supplied); never a number you read off the samples, and not the
record's own event time alone (in `within` or a punctuation's `at`; omit `at` to close a key at its closing record):
the check rejects both as ungrammatical. The profiler accepts these templates only on a sample with a contiguous
stretch of event time of at least 10 x (watermark delay + the bound), where a late record of a closed key could show.

In `NOTES.md`, for each invariant: which stateful operator it could simplify and how, and its violation bound.
**Check:** the grammar, and every correctness invariant holds on both streams.
