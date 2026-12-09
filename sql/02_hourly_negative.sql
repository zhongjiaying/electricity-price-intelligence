-- When is flexible consumption most likely to face negative prices?
SELECT node_id,hour_pacific,dayofweek(operating_date_pacific) AS day_of_week,
       count(*) AS intervals,avg(CAST(is_negative AS DOUBLE)) AS negative_rate,
       avg(lmp_usd_mwh) AS mean_lmp,percentile(lmp_usd_mwh,0.95) AS p95_lmp
FROM prices GROUP BY node_id,hour_pacific,dayofweek(operating_date_pacific)
ORDER BY negative_rate DESC,node_id,hour_pacific
