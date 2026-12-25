-- t0 result as an append-only stream, written with Kafka transactions.
CREATE TABLE trace_t0 (trip BIGINT, do_zone BIGINT, fare BIGINT, `dateTime` TIMESTAMP(3)) WITH (
  'connector' = 'kafka',
  'topic' = '${OUT_TOPIC}',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.transaction.timeout.ms' = '900000',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = '${OUT_TOPIC}',
  'format' = 'json'
);
INSERT INTO trace_t0 SELECT trip, do_zone, fare, `dateTime` FROM dropoff;
