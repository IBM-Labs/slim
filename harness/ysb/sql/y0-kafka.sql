-- y0 result as an append-only stream, written with Kafka transactions.
CREATE TABLE ysb_y0 (ad_id STRING, event_time BIGINT) WITH (
  'connector' = 'kafka',
  'topic' = '${OUT_TOPIC}',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.transaction.timeout.ms' = '900000',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = '${OUT_TOPIC}',
  'format' = 'json'
);
INSERT INTO ysb_y0 SELECT ad_id, event_time FROM ad_events WHERE event_type = 'view';
