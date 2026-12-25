-- t3 result as an upsert stream keyed by (pu_zone, day), written with Kafka transactions.
CREATE TABLE trace_t3 (pu_zone BIGINT, `day` VARCHAR, do_zones BIGINT, PRIMARY KEY (pu_zone, `day`) NOT ENFORCED) WITH (
  'connector' = 'upsert-kafka',
  'topic' = '${OUT_TOPIC}',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.transaction.timeout.ms' = '900000',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = '${OUT_TOPIC}',
  'key.format' = 'json',
  'value.format' = 'json'
);
INSERT INTO trace_t3
SELECT P.pu_zone, DATE_FORMAT(P.`dateTime`, 'yyyy-MM-dd'), COUNT(DISTINCT D.do_zone)
FROM pickup AS P INNER JOIN dropoff AS D ON P.trip = D.trip
GROUP BY P.pu_zone, DATE_FORMAT(P.`dateTime`, 'yyyy-MM-dd');
