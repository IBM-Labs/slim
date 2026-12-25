-- Trace t0: the floor, a projection of every dropoff (no state).
CREATE TABLE trace_t0 (trip BIGINT, do_zone BIGINT, fare BIGINT, `dateTime` TIMESTAMP(3)) WITH ('connector' = 'blackhole');
INSERT INTO trace_t0 SELECT trip, do_zone, fare, `dateTime` FROM dropoff;
