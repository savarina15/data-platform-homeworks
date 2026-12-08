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

WITH vendor_stats AS (
    SELECT vendor_id, count(*) AS trip_count, sum(amount_cents) AS revenue_cents
    FROM team37.team37_taxi
    GROUP BY vendor_id
)
SELECT vendor_id,
       trip_count,
       revenue_cents,
       round(100.0 * trip_count / nullif(sum(trip_count) OVER (), 0), 2) AS trip_share_pct
FROM vendor_stats
ORDER BY trip_count DESC, vendor_id;

WITH po_zonam AS (
    SELECT pickup_zone_id, count(*) AS trip_count
    FROM team37.team37_taxi
    GROUP BY pickup_zone_id
)
SELECT pickups.pickup_zone_id, zones.borough, zones.zone, pickups.trip_count
FROM po_zonam AS pickups
LEFT JOIN public.taxi_zones AS zones ON zones.location_id = pickups.pickup_zone_id
ORDER BY pickups.trip_count DESC, pickups.pickup_zone_id
LIMIT 10;

WITH source_totals AS (
    SELECT count(*) AS trip_count, sum(amount_cents) AS revenue_cents
    FROM team37.team37_taxi
), daily_totals AS (
    SELECT count(*) AS days,
           coalesce(sum(daily.trip_count), 0) AS trip_count,
           sum(daily.revenue_cents) AS revenue_cents
    FROM team37.team37_daily AS daily
)
SELECT mart.days,
       mart.trip_count AS trips_total,
       mart.revenue_cents AS total_revenue_cents,
       mart.trip_count = raw.trip_count AS trip_count_matches,
       mart.revenue_cents IS NOT DISTINCT FROM raw.revenue_cents AS revenue_matches
FROM daily_totals AS mart
CROSS JOIN source_totals AS raw;

SELECT trip_date, trip_count, revenue_cents, avg_distance
FROM team37.team37_daily
ORDER BY trip_date
LIMIT 5;

COMMIT;
