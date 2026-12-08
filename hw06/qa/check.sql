BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT pg_get_table_distributedby('team37.team37_taxi'::regclass) AS distribution_policy;
WITH counts AS (
  SELECT gp_segment_id AS seg, count(*) AS n FROM team37.team37_taxi GROUP BY 1
)
SELECT array_agg(seg::int ORDER BY seg)=ARRAY[0,1]::int[] AND max(n)<=2*min(n) AS balanced,
       string_agg(seg||'='||n, ', ' ORDER BY seg) AS segments,
       round(max(n)::numeric/min(n),5) AS skew FROM counts \gset
\echo segments :segments max/min :skew
\if :balanced
\else
SELECT 1/0 AS invalid_segment_distribution;
\endif

-- Cluster-wide Cloudberry toolkit sizes, including indexes, AO auxiliary relations and TOAST.
SELECT coalesce(sum((sotaidtablesize+coalesce(sotaididxsize,0))),0) AS stored_bytes,
       string_agg(sotaidtablename || '=' || (sotaidtablesize+coalesce(sotaididxsize,0)),
                  ', ' ORDER BY sotaidtablename) AS table_bytes,
       count(*) FILTER (WHERE sotaidtablename IN ('team37_taxi','team37_daily') AND (sotaidtablesize+coalesce(sotaididxsize,0))>0)=2
       AND sum((sotaidtablesize+coalesce(sotaididxsize,0)))<=1000000000 AS fits
FROM gp_toolkit.gp_size_of_table_and_indexes_disk WHERE sotaidschemaname='team37' \gset
\echo team_schema_bytes :stored_bytes
\echo table_bytes :table_bytes
\if :fits
\else
SELECT 1/0 AS invalid_database_size;
\endif

SELECT count(*)=2 AND bool_and(last_analyze IS NOT NULL) AS analyzed,
       string_agg(relname || '=' || coalesce(last_analyze::text, 'missing'),
                  ', ' ORDER BY relname) AS last_analyze
FROM pg_stat_user_tables
WHERE schemaname='team37' AND relname IN ('team37_taxi','team37_daily') \gset
\echo last_analyze :last_analyze
\if :analyzed
\else
SELECT 1/0 AS missing_analyze;
\endif

WITH ref AS (
 SELECT :"pickup"::date AS d,count(*) AS n, sum(:"revenue"::numeric) AS r,avg(:"distance"::numeric) AS a
 FROM team37.team37_taxi GROUP BY 1
), actual AS (
 SELECT :"day" AS d, :"trips" AS n, :"daily_rev" AS r, :"avg_dist" AS a FROM team37.team37_daily
), bad AS (
 SELECT d FROM ref FULL JOIN actual USING(d)
 WHERE d IS NULL OR ref.n IS DISTINCT FROM actual.n OR ref.r IS DISTINCT FROM actual.r
 OR ref.a IS NULL OR actual.a IS NULL OR abs(ref.a-actual.a)>0.005
)
SELECT (SELECT count(*) FROM ref) AS days, (SELECT sum(n) FROM ref) AS trips_total,
 (SELECT sum(r) FROM ref) AS revenue_total,
 NOT EXISTS(SELECT FROM bad) AND (SELECT count(*) FROM actual)=(SELECT count(*) FROM ref) AS matches \gset
\echo days :days trips :trips_total revenue :revenue_total
\if :matches
\else
SELECT 1/0 AS daily_mismatch;
\endif

WITH zones AS (SELECT :"zone_key" AS k FROM public.taxi_zones),
 joined AS (SELECT count(*) AS n,count(z.k) AS matched FROM team37.team37_taxi t
 LEFT JOIN zones z ON z.k=t.:"zone")
SELECT n AS joined_rows, matched AS zone_matches, matched>0 AND n=:trips_total AS valid FROM joined \gset
\echo zone_join_rows :joined_rows matched :zone_matches
\if :valid
\else
SELECT 1/0 AS invalid_zone_join;
\endif
COMMIT;
