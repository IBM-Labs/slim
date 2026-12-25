-- YSB y0: the floor of the speed check (as the taxi trace's t0): every view event, filtered and projected as YSB's
-- first two operators do; no state, no lookup.
CREATE TABLE ysb_y0 (ad_id STRING, event_time BIGINT) WITH ('connector' = 'blackhole');
INSERT INTO ysb_y0 SELECT ad_id, event_time FROM ad_events WHERE event_type = 'view';
