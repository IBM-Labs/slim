# Allowed-lateness spectrum: a second query t5, declared before any t5 result (2026-11-26, ~20:35 UTC)

Why (user's decision, after t4's first sweep): t4's state, counts per (day, pu_zone), is about 260 groups a day and
under 1 MB even for stock Flink, which keeps every day; it cannot show how state grows with L (Prop. prop:live), only
how many records are set aside. t4 stays as run and may be reported; t5 is the same idiom and class with more keys.

**Query t5 (NYC taxi trace, the same data, replay and sweep as t4, harness/lateness/QUERY.md): pickups per zone per hour.**
```sql
SELECT DATE_FORMAT(p.`dateTime`, 'yyyy-MM-dd HH') AS `hour`, p.pu_zone, COUNT(*) AS pickups
FROM pickup p GROUP BY DATE_FORMAT(p.`dateTime`, 'yyyy-MM-dd HH'), p.pu_zone;
```
A per-hour group (an upsert result keyed by (hour, pu_zone)), time-closable: an hour's groups close when the
watermark passes the hour's end. Stock Flink keeps every (hour, zone) group of the 9 months (~6,500 hours x ~260
zones); SLIM's job, with allowed lateness L, keeps the groups of the hours not yet closed at W - L.

**Predicted (Prop. prop:live, before any result):** SLIM's live state ~ (1 h + L) of groups, stock's ~ all hours, so
the state ratio is ~ 6,500 h / (1 h + L) and SLIM's state grows linearly in L; records set aside fall with L as t4's.
