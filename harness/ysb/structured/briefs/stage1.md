## Your stage: 1, the algebraic form

Write `~/work/stage1/algebra.py`, defining `OPS`: the query (`~/work/__QUERY__.sql`, stock plan in
`~/work/__QUERY__-plan.txt`) as a list of `lib.algebra.Map` and `lib.algebra.Keyed` operators. Each `Keyed` operator's
`result(history)` recomputes its current result for one key from that key's whole history, exactly as the SQL defines
it, without any optimisation and without assuming anything about the data (no uniqueness, no ordering, no lifetimes).
Give each stateful operator a `kind` (join, aggregate, topk, dedup, window, other) and a `mode` (upsert, append).
Row fields and formats must be exactly those of the job's output (`OUT` in the skeleton's `__JOB__.java`), with
timestamps as Flink's JSON strings (`lib.events.ts`). `~/work/data/stock-sample.jsonl` holds up to 30 of stock Flink's
own output rows for this query on another, short stream, exactly as Flink's JSON format writes them: format numbers,
decimals, timestamps and nulls the same way (the values differ: it is a different stream).

The query's lookup join reads the static campaigns table: use `lib.ysb.campaigns()` (a dict `ad_id -> campaign_id`)
for it, inside a `Map`.

In `NOTES.md`, say for each operator what state the stock plan keeps and why (from the plan).

**Check:** the final result of `OPS` on `data/dev.jsonl` must equal the exact answer the correctness gate uses.
