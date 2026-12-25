# Tuned stock Flink: what a Flink expert could do without writing a job

Variants of Nexmark's own query files, run through Nexmark's own runner and V2 procedure (vm_run.sh arm
`stock-V`, which swaps in `V/Q.sql` for the run). Each is stock Flink SQL; none uses knowledge a planner could not be
given by a user.

- `tuned/`: general tuning with no query knowledge: object reuse, on the reference backend (ForSt).
- `heap/`: object reuse and the in-memory HashMap state backend, for the queries whose stock state is small (q5, q11:
  about 0.1 GB). Tried first for q4 (2.2 GB of ForSt state): its warm-up spent the heap (3.4 of 3.4 GB) in back-to-back full
  GCs until a TaskManager missed its heartbeat (run stock-tuned-q4-1109-221536), so state of that size does not fit.
- `ttl/`: the lifetime invariant as Flink's (unguarded) state TTL, `table.exec.state.ttl` = 60 s (processing time; the
  agents' guarded lifetimes use 60 s of event time). q4, q9, q19, q20. TTL drops state silently, with no guard.
- `rewrite/`: the query rewritten in SQL so that Flink's planner can bound its state:
  - q4, q9: the join as an interval join, adding `B.dateTime <= A.dateTime + INTERVAL '60' SECOND` (implied by the
    query's own `B.dateTime <= A.expires` whenever auctions last at most 60 s; the longest in the V2 stream lasts
    266 ms), so join state is purged by the watermark;
  - q7: the per-window maximum as a window aggregate joined to the bids with a window join on the same tumbling
    window, instead of a regular join with a time predicate.
Correctness of every variant is checked with the gate (harness/runner/run.py gate Q stock with BS_SQL_VARIANT=V).
- `control/`: stock Flink SQL unchanged (the gate's own query files), gated with the same harness, as the control
  for the variants' restore results on the event-time-windowed queries.
