Hand step (harness/lateness/README.md "The hand step"), one file per KEPT t4 attempt.
- t4:2 (KEPT as filed, run t4-1207-1657, probes PASSED round 0 after amendment 1): T4Job.Count.processElement, guard
  `no_late_records` on the pre-aggregated (day, zone, n) partial from PreAgg; closed-key form (fires on a partial of a day
  already closed and evicted at watermark W: (day + 1) * DAY_MS - 1 <= W). Eviction and guard both use Flink's watermark
  (processWatermark: wm = mark.getTimestamp()); no WATERMARK_DELAY_MS or max-event-time arithmetic. count = n (the
  partial's pickups), zone null for NULL_ZONE. Pod check: apply_lateness.py builds the L = 600 s jar (one site set aside).
- t5:1 (KEPT at safety round 4, run t5-1208-0533): T5Job's keyed count, guard `bd` (per pickup record: PreAgg maps each
  pickup to (hour, zone, trip), no combining, so count = 1); closed-key form: fires on a record whose hour is at or below
  closedUpTo = floor((W + 1 - RETAIN_MS) / HOUR_MS) - 1, with RETAIN_MS = 30 days (the job keeps each hour open 30 days
  past its end, so only records more than ~30 days behind W are set aside). Eviction and guard use Flink's watermark
  (processWatermark: mark.getTimestamp()); closedUpTo is checkpointed (min over subtasks on restore). Pod check:
  apply_lateness.py --query t5 builds the L = 600 s jar (one site set aside).
- t5:2: NOT-PASSED after 4 safety rounds (each round's set-aside build rewrote its guard sites; the probes then reported 0
  set aside and matched neither answer): no sweep.
- t6:1 (KEPT as filed, run t6-1208-0814): T6Job's keyed per-minute count, guard `bounded_disorder` on the (minute, zone, n)
  partial of the PreAgg combiner (count = t.f2); closed-key form with no retention: fires on a partial of a minute
  already closed at the watermark ((minute + 1) * MINUTE - 1 <= W), the minute evicted at once. Watermark from
  processWatermark (max of mark.getTimestamp()). Pod check: the L = 600 s jar builds (one site).
- t6:2 (KEPT as filed, run t6-1208-0814): Agg's guard `no_late_records` on the Partial (minute, zone, count) of its PreAgg
  (count = p.count); closed-key form, no retention (minuteEnd(minute) <= W; evicted at the watermark). Pod check: the
  L = 600 s jar builds (one site).
- t4:1 (filed job, run t4-1207-1657; amendment 2): DayZoneAgg's guard `no_late_records` on the PreAgg partial
  (day, zone, n) (count = d.f2); closed-key form, no retention: closedThrough = floor((W + 1) / DAY_MS) - 1, evicted at
  the watermark. Pod check: the L = 600 s jar builds against the filed jar (--verify-jar).
- t5:2 (filed job, run t5-1208-0103; amendment 2): HourAgg's guard `pickups_in_order` on the PreAgg partial
  (hour, zone, n) (count = t.f2); closed-key form, no retention ((hour + 1) * HOUR_MS <= W; evicted at the watermark).
  Pod check: the L = 600 s jar builds against the filed jar.
