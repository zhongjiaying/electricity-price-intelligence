-- Which locations and months expose buyers to negative and extreme prices?
SELECT node_id, date_format(operating_date_pacific,'yyyy-MM') AS month,
       count(*) AS intervals, avg(lmp_usd_mwh) AS mean_lmp,
       percentile(lmp_usd_mwh,array(0.05,0.50,0.95)) AS price_quantiles,
       sum(CASE WHEN is_negative THEN 1 ELSE 0 END) AS negative_intervals,
       sum(CASE WHEN is_spike_ge_200 THEN 1 ELSE 0 END) AS spike_intervals
FROM prices GROUP BY node_id,date_format(operating_date_pacific,'yyyy-MM')
ORDER BY month,node_id
