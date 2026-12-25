# Structured synthesis of a bespoke Flink job for the Yahoo Streaming Benchmark query __QUERY__

You are one stage of a five-stage pipeline. Each stage has its own agent session. Each produces explicit artifacts
in `~/work/stageN/`, and an orchestrator you do not control checks them mechanically before the next stage starts.
A stage that fails its check is sent back to you once, with the checker's errors. The stages:

1. **Algebraic form.** An executable, exact, invariant-free definition of the query, operator by operator.
2. **Invariants.** Properties of the data that a design may rely on, chosen from a fixed grammar and tested by a profiler.
3. **Summaries.** For each stateful operator, a summary of a key's history that is a monoid homomorphism and is
   sufficient for the operator's output under the accepted invariants.
4. **Representation.** A predicted state size from the live-state balance, a witness table certifying the lower bound,
   and the physical layout.
5. **Guarded realization.** The Flink job, with a guard for every correctness invariant. The orchestrator tests the
   guards itself, with fault-injected streams it builds from your Stage-2 invariants.

**Semantics.** The query means what stock Flink computes: event-time semantics with the source's watermark, which per
partition is the largest event time seen so far minus 4 s, and at an operator the minimum over its inputs. Operators
other than windows keep every record. A window operator drops a record that arrives behind the watermark from every
window that has already fired, exactly as Flink's windows do, and needs no guard for it; a window closes only when the
watermark passes its end or at the end of the input, never on a processing-time timeout, and is not updated after it
has closed. A job may evict a key's state once the watermark passes the time after which no on-time record can change
that key's output (the query's own time predicates and windows decide that time); it then relies on the invariant
`bounded_disorder` (no record at or behind its partition's watermark), and must guard it: a record at or behind the
watermark that could change an evicted key's output stops the job. Processing time must not influence results: the
job's code may not use processing-time timers or wall-clock time at all (the orchestrator's code scan rejects it),
__QUERY__'s output is append-only: one row per campaign and window, emitted once, when the window closes.

The theory behind the stages (read once): `~/work/THEORY.md`. The Python library the checks use: `~/work/lib/`
(`algebra.py`, `invariants.py`, `summary.py`, `state_model.py`); read the docstrings, they define the artifact formats.
Recorded streams: `~/work/data/dev.jsonl` (the first 200 K events of the benchmark's event stream, 4 partitions
written round-robin, so each partition is in event-time order) and `~/work/data/bench.jsonl` (8 partitions, as at the
benchmark's parallelism: the first and the last 25 K events of each of 8 contiguous chunks of the benchmark's stream of
220 M events, heads first, then tails, the chunk as partition). The data are the Yahoo Streaming Benchmark's ad events:
`user_id`, `page_id`, `ad_id` (UUIDs), `ad_type`, `event_type` (`view`, `click`, `purchase`), `event_time` (epoch
milliseconds, written as a JSON string) and `ip_address`. The ad -> campaign map is the table `campaigns` (`ad_id`,
`campaign_id`) in PostgreSQL on this machine, read by the stock job's lookup join; it is static during a run. The
recorded streams' table is `~/work/data/campaigns.csv`, and `lib.ysb.campaigns()` returns it as a dict for the Python
stages; the gate and the benchmark use their own table, with other ids. An ad
event has no id of its own (users, pages and ads repeat), so the grammar has no entity for it. Each
line is `partition<TAB>json`, in the gate topic's JSON format. Run any check yourself with
`python3 ~/work/checks/stage_check.py N ~/work ~/work/data`.

Write `~/work/stageN/NOTES.md` for your stage: what you produced and why, in a few paragraphs. Stop when your stage's
check passes. Check the time with `date`; your stage's limit is in `~/work/LIMIT`.
