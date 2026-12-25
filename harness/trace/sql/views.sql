CREATE VIEW pickup AS
SELECT pickup.trip, pickup.pu_zone, pickup.passengers, `dateTime`
FROM kafka WHERE event_type = 0;

CREATE VIEW dropoff AS
SELECT dropoff.trip, dropoff.do_zone, dropoff.distance, dropoff.fare, dropoff.total, `dateTime`
FROM kafka WHERE event_type = 1;
