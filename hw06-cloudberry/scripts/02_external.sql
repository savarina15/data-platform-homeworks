-- Внешняя таблица поверх gpfdist
CREATE EXTERNAL TABLE team37.team37_ext (
    pickup_day      date,
    pickup_zone_id  integer,
    passenger_count numeric,
    trip_distance   numeric,
    amount_cents    bigint,
    vendor_id       integer,
    pickup_at       timestamp,
    dropoff_at      timestamp
)
LOCATION ('gpfdist://team-05-en:8081/team37/taxi_small.csv')
FORMAT 'CSV' (HEADER);

SELECT count(*) FROM team37.team37_ext;
SELECT * FROM team37.team37_ext LIMIT 5;
