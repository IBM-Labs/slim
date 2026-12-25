-- Trace t3: per pickup zone and day, the number of distinct dropoff zones of its trips (join + distinct count).
CREATE TABLE trace_t3 (pu_zone BIGINT, `day` VARCHAR, do_zones BIGINT) WITH ('connector' = 'blackhole');
INSERT INTO trace_t3
SELECT P.pu_zone, DATE_FORMAT(P.`dateTime`, 'yyyy-MM-dd'), COUNT(DISTINCT D.do_zone)
FROM pickup AS P INNER JOIN dropoff AS D ON P.trip = D.trip
GROUP BY P.pu_zone, DATE_FORMAT(P.`dateTime`, 'yyyy-MM-dd');
