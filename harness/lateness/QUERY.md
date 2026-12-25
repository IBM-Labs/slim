# Allowed-lateness spectrum: the query and setup, fixed before any result (2026-11-26, ~11:00 UTC)

Decision: the authors' design notes (not included) (allowed-lateness spectrum; most-defensible setups). Paper: §3.4 (a bespoke job
offers allowed lateness L for every non-windowed operator: it evicts a key once the watermark passes e_k + L and its
guard fires only on a record behind W - L; windows keep the query's own delay) and Proposition prop:live (live state
grows linearly in L and stays constant in the stream's length). Later changes may fix syntax only.

**Query t4 (NYC taxi trace, the same TLC yellow 2015-01..09 data as t1-t3): pickups per zone per day.**
```sql
SELECT DATE_FORMAT(p.`dateTime`, 'yyyy-MM-dd') AS `day`, p.pu_zone, COUNT(*) AS pickups
FROM pickup p GROUP BY DATE_FORMAT(p.`dateTime`, 'yyyy-MM-dd'), p.pu_zone;
```
A per-day group (as Nexmark q16 and t3): an upsert result keyed by (day, zone). Stock Flink keeps every (day, zone)
group for the whole stream; the query is time-closable (a day's groups close when the watermark passes the day's end).

**Replay order (real disorder, not modelled):** a TLC trip record is produced when the trip ends, so the trace is
replayed in drop-off order, with the pick-up time as the pickup event's event time; a pickup's delay is its trip's
duration (heavy-tailed, as in the data). Watermark: largest event time per split minus 4 s, as every query here.

**Sweep:** SLIM's t4 job (pipeline run as for t1-t3, then L edited by hand into its guard and eviction: evict a day
once W passes day end + L, set aside a record behind W - L) for L in {0, 1 min, 10 min, 1 h, 1 day}; stock t4 once
(exact on the full input). Report per L: live state (at a fixed point and its maximum), gain over stock (Cores x Time
over the same events), and records set aside per day; check the output is exact on the admitted input.

**Predicted (Prop. prop:live, before any result):** SLIM's live state ~ (1 day + L) of groups, stock's ~ all days
(270), so the gain grows with the stream's length; records set aside fall with L as the trip-duration tail.

**Note (2026-11-27, replay detail; no change of the query or the sweep):** in the drop-off replay each trip is emitted
at its end, max(pickup, drop-off): the drop-off, except for the 1,341 trips (0.0012%) whose clock has them end before
they start, which are emitted at their pickup time; and both events of a trip go to the same partition (round-robin per
trip). Found in the first t4 sweep: four such trips with drop-off clocks of 1900-2012 and 2015 pickups come first in
drop-off order and set the splits' watermark months ahead (harness/lateness/README.md, "Why per trip and max(pickup,
drop-off)").
