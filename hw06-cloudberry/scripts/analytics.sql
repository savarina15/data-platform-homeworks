\set ON_ERROR_STOP on
BEGIN;

CREATE TABLE team37.team37_daily AS
SELECT rides.pickup_day AS trip_date,
       count(*) AS trip_count,
       sum(rides.amount_cents) AS revenue_cents,
       avg(rides.trip_distance) AS avg_distance
FROM team37.team37_taxi AS rides
GROUP BY rides.pickup_day
DISTRIBUTED BY (trip_date);

ANALYZE team37.team37_daily;

\ir analytics_queries.sql

COMMIT;
