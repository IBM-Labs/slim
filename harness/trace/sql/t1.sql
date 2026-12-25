-- Trace t1: trips and fares per pickup zone, over trips whose pickup and dropoff have both arrived (join + aggregate).
CREATE TABLE trace_t1 (pu_zone BIGINT, trips BIGINT, fare BIGINT) WITH ('connector' = 'blackhole');
INSERT INTO trace_t1
SELECT P.pu_zone, COUNT(*), SUM(D.fare)
FROM pickup AS P INNER JOIN dropoff AS D ON P.trip = D.trip
GROUP BY P.pu_zone;
