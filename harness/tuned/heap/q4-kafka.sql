SET 'pipeline.object-reuse' = 'true';
SET 'state.backend.type' = 'hashmap';
-- q4 result as an upsert stream keyed by category, written with Kafka transactions.
CREATE TABLE nexmark_q4 (
  category BIGINT,
  final BIGINT,
  PRIMARY KEY (`category`) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = '${OUT_TOPIC}',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.transaction.timeout.ms' = '900000',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = '${OUT_TOPIC}',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO nexmark_q4
SELECT
    Q.category,
    AVG(Q.final)
FROM (
    SELECT MAX(B.price) AS final, A.category
    FROM auction A, bid B
    WHERE A.id = B.auction AND B.`dateTime` BETWEEN A.`dateTime` AND A.expires
    GROUP BY A.id, A.category
) Q
GROUP BY Q.category;