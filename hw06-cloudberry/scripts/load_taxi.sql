\set ON_ERROR_STOP on
BEGIN;

CREATE TABLE team37.team37_taxi AS
SELECT pickup_day, pickup_zone_id, passenger_count, trip_distance,
       amount_cents, vendor_id, pickup_at, dropoff_at
FROM team37.team37_ext
DISTRIBUTED BY (pickup_at);

ANALYZE team37.team37_taxi;
COMMIT;
