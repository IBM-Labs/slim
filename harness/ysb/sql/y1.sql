-- YSB y1 (harness/ysb/QUERY.md): views per campaign per 10-s tumbling window of event time. The ad -> campaign map is a
-- lookup join on the JDBC table campaigns (views.sql, full cache). Append-only: one row per campaign and window, emitted
-- when the watermark closes the window. Window bounds in UTC (TIMESTAMP_LTZ time attribute)
SET 'table.local-time-zone' = 'UTC';
CREATE TABLE ysb_y1 (campaign_id STRING, window_end TIMESTAMP(3), cnt BIGINT) WITH ('connector' = 'blackhole');
INSERT INTO ysb_y1
SELECT campaign_id, window_end, COUNT(*) AS cnt
FROM TABLE(TUMBLE((SELECT e.ad_id, e.ts, c.campaign_id FROM ad_events AS e
                         JOIN campaigns FOR SYSTEM_TIME AS OF e.pt AS c ON e.ad_id = c.ad_id
                         WHERE e.event_type = 'view'), DESCRIPTOR(ts), INTERVAL '10' SECOND))
GROUP BY campaign_id, window_start, window_end;
