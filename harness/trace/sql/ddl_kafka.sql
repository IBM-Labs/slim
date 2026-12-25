-- The taxi trace's Kafka topic (pickups and dropoffs, harness/trace/convert.py), topic name from ${TOPIC}.
CREATE TABLE kafka (
    event_type int,
    pickup ROW<trip BIGINT, pu_zone BIGINT, passengers BIGINT, `dateTime` TIMESTAMP(3)>,
    dropoff ROW<trip BIGINT, do_zone BIGINT, distance BIGINT, fare BIGINT, total BIGINT, `dateTime` TIMESTAMP(3)>,
    `dateTime` AS
        CASE
            WHEN event_type = 0 THEN pickup.`dateTime`
            ELSE dropoff.`dateTime`
        END,
    WATERMARK FOR `dateTime` AS `dateTime` - INTERVAL '4' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = '${TOPIC}',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = '${GROUP}',
    'scan.startup.mode' = 'earliest-offset',
    'scan.bounded.mode' = 'latest-offset',
    'sink.partitioner' = 'round-robin',
    'format' = 'json'
);
