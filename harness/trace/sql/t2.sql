-- Trace t2: the 10 busiest pickup zones in each 1-hour tumbling window of pickup time (ties: lower zone first).
CREATE TABLE trace_t2 (window_start TIMESTAMP(3), window_end TIMESTAMP(3), pu_zone BIGINT, num BIGINT) WITH ('connector' = 'blackhole');
INSERT INTO trace_t2
SELECT window_start, window_end, pu_zone, num FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY num DESC, pu_zone ASC) AS rownum
  FROM (
    SELECT window_start, window_end, pu_zone, COUNT(*) AS num
    FROM TABLE(TUMBLE(TABLE pickup, DESCRIPTOR(`dateTime`), INTERVAL '1' HOUR))
    GROUP BY window_start, window_end, pu_zone))
WHERE rownum <= 10;
