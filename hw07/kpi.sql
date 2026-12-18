-- Три карточки за весь период, включая поездки до января 2024 года.
SELECT count(*) AS trips,
       sum(amount_usd) AS revenue_usd,
       round(avg(amount_usd), 2) AS average_fare_usd
FROM team37.team37_taxi_dataset;

-- Обе дневные диаграммы используют дату посадки.
SELECT pickup_day, count(*) AS trips, sum(amount_usd) AS revenue_usd
FROM team37.team37_taxi_dataset
GROUP BY pickup_day
ORDER BY pickup_day;
