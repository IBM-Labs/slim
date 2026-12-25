# YSB probe: the query, fixed before any result (2026-11-26, ~10:50 UTC)

Decisions: the authors' design notes (not included) (YSB probe; most-defensible setups). This file is committed before any job,
reference or measurement exists; later changes may fix syntax only, never semantics.

**Benchmark.** Yahoo Streaming Benchmark (github.com/yahoo/streaming-benchmarks), its one query, as specified there:
ad events (JSON) with `user_id`, `page_id`, `ad_id` (UUIDs), `ad_type` in {banner, modal, sponsored-search, mail,
mobile}, `event_type` in {view, click, purchase} (uniform), `event_time` (ms), `ip_address`. 100 campaigns, 10 ads each
(1,000 ad ids), uniform over ads. Per event: keep `view` events, project (`ad_id`, `event_time`), map `ad_id` to its
`campaign_id`, and count events per campaign per 10-s tumbling window of `event_time`. Output: (`campaign_id`,
`window_end`, `count`).

**Deviations, the same for both arms (stated in the paper):**
- Procedure and metric are Nexmark's (as for the taxi trace): single machine, Kafka source, CPU (Cores x Time) of the
  TaskManager over a fixed number of events; YSB itself prescribes window latency at a given throughput.
- The ad -> campaign map lives in PostgreSQL on the VM (YSB: Redis) and is read through Flink SQL's standard lookup join
  with the full cache (`lookup.cache = FULL`), as YSB's own Flink implementation caches the map it reads from Redis.
- Event time: the generator's event_time; watermark = largest event time per split minus 4 s, as every Nexmark query
  here; windows fire on the watermark (YSB's reference implementation updates windows as events arrive and writes them
  to Redis; we emit each window once, when it closes, to a Kafka sink as every other query here).
- Sink: the harness's discarding `readall` sink (bench) / exactly-once Kafka sink (gate), as for Nexmark and taxi.
- The acceptance test, the fault-injected streams and the measurement use a second campaigns table (other ad and
  campaign ids) than the recorded streams the agent sees, so the job must read the table at run time; the pipeline is
  unchanged (decided 2026-11-26, before any job).

**Stock arm (Flink SQL, Flink 2.3.0; JDBC connector flink-connector-jdbc-postgres 4.1.0-2.2, as the Kafka connector's
2.2 build already runs here):**
```sql
CREATE TABLE ad_events (user_id STRING, page_id STRING, ad_id STRING, ad_type STRING, event_type STRING,
  event_time BIGINT, ip_address STRING,
  ts AS TO_TIMESTAMP_LTZ(event_time, 3), pt AS PROCTIME(),
  WATERMARK FOR ts AS ts - INTERVAL '4' SECOND) WITH ('connector' = 'kafka', ...);
CREATE TABLE campaigns (ad_id STRING, campaign_id STRING, PRIMARY KEY (ad_id) NOT ENFORCED)
  WITH ('connector' = 'jdbc', 'url' = 'jdbc:postgresql://localhost:5432/ysb', 'table-name' = 'campaigns',
        'lookup.cache' = 'FULL', ...);
-- y1: views per campaign per 10-s event-time window
SELECT c.campaign_id, window_end, COUNT(*) AS cnt
FROM TABLE(TUMBLE(TABLE (SELECT e.ad_id, e.ts, c.campaign_id FROM ad_events e
                         JOIN campaigns FOR SYSTEM_TIME AS OF e.pt AS c ON e.ad_id = c.ad_id
                         WHERE e.event_type = 'view'), DESCRIPTOR(ts), INTERVAL '10' SECOND))
GROUP BY campaign_id, window_start, window_end;
```
(If Flink 2.3 rejects the window TVF over the lookup join, the same semantics through a view or the legacy
`GROUP BY TUMBLE(ts, INTERVAL '10' SECOND), campaign_id` are allowed; syntax only.)

**SLIM arm:** the pipeline unchanged, with this query and the ad-event schema, as on the taxi trace (a third schema).

**Predicted (Table tab:classes, before any result):** the query is window-bounded (W class: state = open windows x
campaigns), so the gain comes from operators only, in the range of the stateless Nexmark queries (lower if JSON parsing
is charged to both arms).

**Syntax fixes (2026-11-26, before any job or measurement; `harness/ysb/sql/y1.sql`):** Flink 2.3's parser rejects
`TUMBLE(TABLE (SELECT ...), ...)`; the subquery is passed as `TUMBLE((SELECT ...), DESCRIPTOR(ts), INTERVAL '10' SECOND)`.
The outer select list names `campaign_id` (the alias `c` is not in scope there). Window bounds are computed with
`table.local-time-zone = 'UTC'` (the time attribute is a TIMESTAMP_LTZ). Semantics unchanged.
