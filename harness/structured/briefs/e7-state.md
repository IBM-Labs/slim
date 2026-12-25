## Your stage: an ablation variant of an accepted job (bespoke state, generic operators)

`~/work/src/` holds a job for this query that passed every check of the pipeline (`~/work/final.jar` is its build,
`~/work/stage5/` its notes). It differs from stock Flink in two ways: the state it keeps (the Stage-3 summary in the
Stage-4 layout, with its eviction) and its operators (code written for this query). For an ablation, write a variant
that keeps exactly the job's state but uses generic operators, so that a measurement can tell how much of the gain
comes from the state alone. This variant is measured, not shipped; do not optimize it beyond what is written here.

Keep unchanged in content: everything about state. What each stateful operator stores (the Stage-3 summary), any
pre-filter or pre-aggregation before the shuffle that the job does with it (Stage 3's merge), the Stage-4
representation (including heap structures snapshotted through `OwnedState` and the codes of its dictionary, if the
job uses them, and how its timers retire state), when state is evicted, and every guard.

Make generic: the operators around that state. Follow the operator structure of the Stage-1 plan (one Flink operator
per operator of the plan; no hand-fused stages beyond what Flink chains by itself), pass Flink's generic
`org.apache.flink.types.Row` between operators instead of typed records or primitives, parse and project with plain
code, and leave object reuse off. Inside a stateful operator, the summary may keep its own representation (that is
state, and stays).

Build `target/candidate.jar` and run `exp2-gate` until `GATE PASS`. Measure the variant once with
`exp2-bench JAR --nexmark` and write `~/work/REPORT.md`: what you changed against the accepted job, what you kept,
and the measurement. Leave `~/work/final.jar`. Stages 1-4 are frozen, as before.
**Check:** Stages 1-4 unchanged; the full gate (replay and rescales 4->2, 4->8, 8->3), the orchestrator's violation streams.
