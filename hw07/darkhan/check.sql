SELECT zone AS area, count(*) AS cnt
FROM team37.team37_taxi_dataset
GROUP BY zone ORDER BY cnt DESC, area LIMIT 10;

SELECT zone AS area, sum(amount_usd) AS gross
FROM team37.team37_taxi_dataset
GROUP BY zone ORDER BY gross DESC, area LIMIT 10;

SELECT CASE
    WHEN trip_distance IS NULL THEN '99 Нет данных'
    WHEN trip_distance < 0 THEN '00 Отрицательные'
    WHEN trip_distance < 1 THEN '01 [0,1)'
    WHEN trip_distance < 2 THEN '02 [1,2)'
    WHEN trip_distance < 3 THEN '03 [2,3)'
    WHEN trip_distance < 5 THEN '04 [3,5)'
    WHEN trip_distance < 10 THEN '05 [5,10)'
    WHEN trip_distance < 20 THEN '06 [10,20)'
    ELSE '07 20+'
END AS span, count(*) AS cnt
FROM team37.team37_taxi_dataset
GROUP BY 1 ORDER BY 1;

SELECT coalesce(cast(passenger_count AS text), 'Нет данных') AS pax, count(*) AS cnt
FROM team37.team37_taxi_dataset
GROUP BY 1 ORDER BY 1;

SELECT z.zone AS area, count(*) AS cnt, sum(t.amount_cents) / 100.0 AS fare
FROM team37.team37_taxi AS t
LEFT JOIN public.taxi_zones AS z ON z.location_id = t.pickup_zone_id
GROUP BY z.zone ORDER BY cnt DESC, area LIMIT 10;

SELECT count(*) AS itog, sum(amount_usd) AS gross, count(*) = 4740 AS ok
FROM team37.team37_taxi_dataset
WHERE vendor_id = 2 AND zone = 'JFK Airport' AND pickup_day = '2024-01-01';
