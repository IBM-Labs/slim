-- y1's exact answer in batch mode (harness/runner/sql_reference.py reads QUERY-batch.sql when it exists): a lookup join
-- on PROCTIME has no batch meaning, so the reference joins the same JDBC table with a regular equi-join. The semantics
-- are the same because the map is static during a run (every view finds its ad's one campaign either way).
SET 'table.local-time-zone' = 'UTC';
CREATE TABLE ysb_y1 (campaign_id STRING, window_end TIMESTAMP(3), cnt BIGINT) WITH ('connector' = 'blackhole');
INSERT INTO ysb_y1
SELECT campaign_id, window_end, COUNT(*) AS cnt
FROM TABLE(TUMBLE((SELECT e.ad_id, e.ts, c.campaign_id FROM ad_events AS e
                         JOIN campaigns AS c ON e.ad_id = c.ad_id
                         WHERE e.event_type = 'view'), DESCRIPTOR(ts), INTERVAL '10' SECOND))
GROUP BY campaign_id, window_start, window_end;
