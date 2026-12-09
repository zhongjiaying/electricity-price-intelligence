SELECT node_id,month(operating_date_pacific) AS month,hour_pacific,
 count(*) AS intervals,100.0*count(*) FILTER (WHERE lmp_usd_mwh<0)/count(*) AS negative_pct
FROM prices GROUP BY node_id,month,hour_pacific ORDER BY node_id,month,hour_pacific
