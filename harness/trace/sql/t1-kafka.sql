-- t1 result as an upsert stream keyed by pu_zone, written with Kafka transactions.
CREATE TABLE trace_t1 (pu_zone BIGINT, trips BIGINT, fare BIGINT, PRIMARY KEY (pu_zone) NOT ENFORCED) WITH (
  'connector' = 'upsert-kafka',
  'topic' = '${OUT_TOPIC}',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.transaction.timeout.ms' = '900000',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = '${OUT_TOPIC}',
  'key.format' = 'json',
  'value.format' = 'json'
);
INSERT INTO trace_t1
SELECT P.pu_zone, COUNT(*), SUM(D.fare)
FROM pickup AS P INNER JOIN dropoff AS D ON P.trip = D.trip
GROUP BY P.pu_zone;
