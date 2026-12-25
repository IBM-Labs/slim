# Allowed-lateness spectrum: t6, completing a granularity series, declared before any t6 result (2026-11-27, ~01:15 UTC)

Why (user's decision, after the t4 and t5 sweeps): the per-day (t4) and per-hour (t5) groups keep too little state
(stock: <1 MB and ~10 MB) for the state-vs-L curve of Prop. prop:live to stand out, and their cost is nearly all reading
the trace. The experiment becomes one sweep over group granularity, day (t4), hour (t5), minute (t6); all three are
reported, and t4 and t5 were run first.

**Query t6 (same data, replay, sweep and rules as t4/t5): pickups per zone per minute.**
```sql
SELECT DATE_FORMAT(p.`dateTime`, 'yyyy-MM-dd HH:mm') AS `minute`, p.pu_zone, COUNT(*) AS pickups
FROM pickup p GROUP BY DATE_FORMAT(p.`dateTime`, 'yyyy-MM-dd HH:mm'), p.pu_zone;
```
A per-minute group (upsert keyed by (minute, pu_zone)), time-closable. Stock Flink keeps every (minute, zone) group of
the 9 months (up to ~390,000 minutes x ~260 zones, bounded by the ~111 M pickups); SLIM's job keeps the groups of the
minutes not yet closed at W - L.

**Predicted (Prop. prop:live, before any result):** SLIM's live state ~ (1 min + L) of groups, stock's ~ all minutes, so
SLIM's state grows linearly in L and stays orders of magnitude below stock's for L up to hours; with stock's state
backend dominating its cost at this size, the gain over stock grows well above t4's and t5's.
