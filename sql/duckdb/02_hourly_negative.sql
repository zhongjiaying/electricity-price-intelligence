-- DuckDB dow is Sunday=0; Spark dayofweek is Sunday=1.
SELECT node_id, hour_pacific, dayofweek(operating_date_pacific)+1 AS day_of_week,
       count(*) AS intervals,
       count(*) FILTER (WHERE lmp_usd_mwh < 0)::DOUBLE / count(*) AS negative_rate,
       avg(lmp_usd_mwh) AS mean_lmp, quantile_cont(lmp_usd_mwh,0.95) AS p95_lmp
FROM prices GROUP BY node_id,hour_pacific,day_of_week
ORDER BY node_id,hour_pacific,day_of_week
