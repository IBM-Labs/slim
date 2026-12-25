## Addendum for this run: keys with a bounded lifetime (guarded)

This run tests one specific idea; apply it in addition to everything above.

**The idea.** In steady state a job's state is (arrival rate of retained items) x (how long each item
is kept) x (bytes per item). A plan that keeps every auction forever has state that grows linearly
with the stream. But in this data an auction stops receiving bids shortly after it opens (see
`DATA_PROFILE.txt`, "auction open -> its last bid"). If the job drops an auction's state once the
auction can no longer receive bids that change the result, the state stays bounded by the number of
*live* auctions, however long the stream runs.

**The rule: exact or stop.** The lifetime is an observed fact, not a guarantee, so it must be guarded:
- Choose when an auction counts as closed from what you measure in the data, in the order the job
  actually sees records (processing order across all source subtasks, not only event time), with a
  wide margin over the largest delay you observe (the benchmark runs ~1000x longer than the gate topic).
  Measure it with `profile_data.py` (extend it) on the gate topic and with the benchmark.
- Keep a compact, checkpointed record that an auction was closed (e.g. one bit per auction id in a
  dense array with a fallback for ids outside its range).
- If a record arrives that could still change the output of a closed auction, the job must not emit
  a wrong answer: throw an exception naming the auction (`IllegalStateException("lifetime guard: ...")`),
  so the job fails rather than being silently wrong. Records for a closed auction that provably
  cannot change the output may be ignored, if you keep what is needed to decide that.
- The full gate (replay and rescale) must still pass, and the guard must never fire on the gate topic
  or in your benchmark runs.

**Report.** In REPORT.md add a section "Lifetime guard": the closing rule and margin, the evidence
for it (largest observed delay, on which data), the state of the guard (bytes per auction), what
happens on a violation, the checkpoint size at the end of each benchmark you ran, and the Cores x Time.

**If your starting job is an earlier bespoke job** (it already passes the gate and keeps every auction
forever): keep its design and change only what the lifetime guard needs. Get the guarded version through
the full gate first, then run `exp2-bench JAR --nexmark` once and report its Cores x Time and final
checkpoint size against the starting job's.
