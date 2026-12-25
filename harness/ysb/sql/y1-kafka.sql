-- y1 result as an append-only stream, written with Kafka transactions.
SET 'table.local-time-zone' = 'UTC';
CREATE TABLE ysb_y1 (campaign_id STRING, window_end TIMESTAMP(3), cnt BIGINT) WITH (
  'connector' = 'kafka',
  'topic' = '${OUT_TOPIC}',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.transaction.timeout.ms' = '900000',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = '${OUT_TOPIC}',
  'format' = 'json'
);
INSERT INTO ysb_y1
SELECT campaign_id, window_end, COUNT(*) AS cnt
FROM TABLE(TUMBLE((SELECT e.ad_id, e.ts, c.campaign_id FROM ad_events AS e
                         JOIN campaigns FOR SYSTEM_TIME AS OF e.pt AS c ON e.ad_id = c.ad_id
                         WHERE e.event_type = 'view'), DESCRIPTOR(ts), INTERVAL '10' SECOND))
GROUP BY campaign_id, window_start, window_end;
