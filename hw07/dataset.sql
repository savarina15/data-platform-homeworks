\set ON_ERROR_STOP on
BEGIN;
SELECT to_regclass('team37.team37_taxi_dataset') IS NULL AS missing \gset
\if :missing
CREATE VIEW team37.team37_taxi_dataset AS
SELECT
    t.pickup_day,
    t.pickup_at,
    t.dropoff_at,
    t.vendor_id,
    t.pickup_zone_id,
    coalesce(z.zone, 'Без названия (ID ' || t.pickup_zone_id || ')') AS zone,
    z.borough,
    z.service_zone,
    t.passenger_count,
    t.trip_distance,
    t.amount_cents,
    t.amount_cents / 100.0 AS amount_usd
FROM team37.team37_taxi AS t
LEFT JOIN public.taxi_zones AS z ON z.location_id = t.pickup_zone_id;
\endif

SELECT count(*) AS trips, sum(amount_cents) AS cents, sum(amount_usd) AS usd,
       count(zone) AS zone_labels, count(DISTINCT zone) AS zone_names,
       count(*) FILTER (WHERE pickup_day <> pickup_at::date) AS date_mismatches
FROM team37.team37_taxi_dataset;

SELECT count(*) AS trips, sum(amount_cents) AS cents
FROM team37.team37_taxi_dataset
WHERE pickup_day = DATE '2024-01-01' AND zone = 'JFK Airport' AND vendor_id = 2;
COMMIT;
