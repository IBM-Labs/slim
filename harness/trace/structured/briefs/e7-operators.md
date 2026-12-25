## Your stage: an ablation variant of an accepted job (bespoke operators, stock state)

`~/work/src/` holds a job for this query that passed every check of the pipeline (`~/work/final.jar` is its build,
`~/work/stage5/` its notes). It differs from stock Flink in two ways: the state it keeps (the Stage-3 summary in the
Stage-4 layout, with its eviction) and its operators (code written for this query). For an ablation, write a variant
that keeps the job's operators but the state stock Flink's plan keeps, so that a measurement can tell how much of the
gain comes from the operators alone. This variant is measured, not shipped; do not optimize it beyond what is written
here.

Keep: the job's operator code. Its fused stages, typed records or primitives between operators, parsing and
projection, object reuse, and its pre-filter of records the query never uses (records no stock operator would keep).

Replace the state by what the stock SQL plan keeps, for each operator of the Stage-1 plan, in Flink-managed keyed
state on the configured state backend (no raw keyed state, no heap tables of your own): for a regular join, every row
of both inputs per join key, kept forever; for a group aggregate, one accumulator per group, kept forever; for a window
or interval operator, its contents until the watermark closes it, as Flink's window and interval operators do; for a
rank or top-k, the rows Flink's rank operator keeps per partition key; for deduplication, the kept row per key. No
summary that relies on an invariant, no eviction the stock plan does not do, no pre-aggregation before the shuffle the
stock plan does not do. The variant relies on no invariant, so it needs no guard, and it must stay exact on every stream.

Build `target/candidate.jar` and run `exp2-gate` until `GATE PASS`. Measure the variant once with
`exp2-bench JAR --nexmark` and write `~/work/REPORT.md`: what you changed against the accepted job, what you kept,
and the measurement. Leave `~/work/final.jar`. Stages 1-4 are frozen, as before.
**Check:** Stages 1-4 unchanged; the full gate (replay and rescales 4->2, 4->8, 8->3), the orchestrator's violation streams.
