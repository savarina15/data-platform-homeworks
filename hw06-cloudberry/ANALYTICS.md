# Аналитика HW6

Запуск из корня репозитория на сервере Cloudberry:

```bash
psql -X -P pager=off -d idp -f hw06-cloudberry/scripts/analytics.sql
```

Скрипт читает `team37.team37_taxi`, считает поездки и выручку по поставщикам и выводит топ зон посадки через `LEFT JOIN` с `public.taxi_zones`.

Витрина `team37.team37_daily` содержит число поездок, выручку в центах и среднюю дистанцию за каждый день. Ключ распределения — `trip_date`, поскольку на каждую дату приходится одна строка. После создания витрины выполняется `ANALYZE`.

Проверка 08.12.2026: **6 дат, 100 000 поездок, 300 438 042 цента**. Число поездок и выручка совпали с исходной таблицей. У поставщиков 1 и 2 было 22 872 и 77 128 поездок соответственно. Лидер по посадкам — JFK Airport (8 035 поездок).

Параметры для командной QA:

```bash
export ANALYTICS=hw06-cloudberry/scripts/analytics.sql
export PICKUP=pickup_day REVENUE=amount_cents PICKUP_ZONE=pickup_zone_id
export ZONE_KEY=location_id DAILY_REVENUE=revenue_cents
```
