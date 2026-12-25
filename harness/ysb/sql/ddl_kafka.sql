-- YSB's ad events (harness/ysb/QUERY.md; harness/ysb/ysbgen.py), topic name from ${TOPIC}. event_time is YSB's string of
-- epoch milliseconds, read as BIGINT by Flink's JSON format; the watermark is every Nexmark query's here.
CREATE TABLE ad_events (
    user_id STRING,
    page_id STRING,
    ad_id STRING,
    ad_type STRING,
    event_type STRING,
    event_time BIGINT,
    ip_address STRING,
    ts AS TO_TIMESTAMP_LTZ(event_time, 3),
    pt AS PROCTIME(),
    WATERMARK FOR ts AS ts - INTERVAL '4' SECOND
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
