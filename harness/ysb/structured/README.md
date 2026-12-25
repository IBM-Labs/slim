# The structured, math-based agent (paper, Section 4)

Five stages, each a separate Claude Code session with its own brief, each followed by a mechanical check that the
orchestrator runs as a different OS user (the agent never sees the exact answers):

| Stage | Artifact (in the agent's `~/work/stageN/`) | Check (`checks/stage_check.py N`) |
|---|---|---|
| 1 algebraic form | `algebra.py`: the query as `Map`/`Keyed` operators (`lib/algebra.py`) | its result on the dev stream equals the gate's exact answer (`checks/refcompare.py`) |
| 2 invariants | `invariants.json` in the grammar of `lib/invariants.py` | profiled on the dev stream and on the heads and tails of the benchmark's 8 splits; a violated correctness invariant is rejected |
| 3 summaries | `summary_OP.py` per stateful operator (`lib/summary.py`) | homomorphism laws, commutativity across partitions, sufficiency on every key and prefix, split/merge, claimed-irrelevant edits |
| 4 representation | `model.json`: live-state balance, witness tables, layout (`lib/state_model.py`) | witness tables distinguish every pair; finite lifetimes must name an accepted correctness invariant |
| 5 guarded job | the Flink job, `final.jar`, one violation stream per correctness invariant | full gate (replay, 4->2, 4->8, 8->3, barrier); each violation stream through the gate; guard necessity via the Stage-3 summaries; speed check against the generator floor (up to 2 rounds with the measurement and a CPU profile) |

Files:
- `orchestrate.sh QUERY`: the driver (VM-specific, like `harness/runner/vm/agent.sh`). Environment: `STAGE_MIN`,
  `STAGE5_MIN`, `STAGE_USD`, `STAGE5_USD`, `CAP_USD` (total inner-agent spend across runs, read from
  `build/structured-runs/ledger.txt` plus every run's `stages.json`), `FLOOR_JAR`, `REF_JAR`, `SPEED_FACTOR`, `SPEED_ROUNDS`.
- `briefs/`: `COMMON.md`, `THEORY.md` and one brief per stage.
- `lib/`: the Python libraries the artifacts are written against; `Dump.java` (generator events in the gate topic's
  JSON, optionally the heads and tails of each split of a long stream) and `Produce.java` (a JSONL stream into a Kafka topic).
- `checks/`: `stage_check.py`, `refcompare.py` (Stage 1 vs the gate's references), `make_ref.py` (exact answers for
  a violation stream, from the Stage-1 algebraic form).
- `examples/q20/`: a hand-written Stage-1 and Stage-3 artifact used to test the checks.

Runs are archived in `results/agent-runs/QUERY-struct*` (job source, report, `stages.json`, every stage's artifacts).

## YSB fork (2026-11-26)

This directory is a copy of the trace fork `harness/trace/structured` (see `FORKED_FROM`) for the Yahoo Streaming
Benchmark probe's query y1 (`harness/ysb/QUERY.md`), with the ad-event schema as a third schema. What changed and why
is listed in `harness/ysb/README.md` ("Pipeline fork"); the local validation is in `tests/validate_pipeline.py` and
`harness/ysb/validation/`. The trace fork's own notes follow.

## Trace fork (2026-11-18)

This directory is a copy of `harness/structured` for YSB. The
changes are in this directory.
The Nexmark-only drivers of the original are not copied.
