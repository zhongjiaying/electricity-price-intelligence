-- Independently derive risk flags from numeric LMP, not stored Spark flags.
SELECT node_id, strftime(operating_date_pacific, '%Y-%m') AS month,
       count(*) AS intervals, avg(lmp_usd_mwh) AS mean_lmp,
       quantile_cont(lmp_usd_mwh, [0.05,0.50,0.95]) AS price_quantiles,
       count(*) FILTER (WHERE lmp_usd_mwh < 0) AS negative_intervals,
       count(*) FILTER (WHERE lmp_usd_mwh >= 200) AS spike_intervals
FROM prices GROUP BY node_id, month ORDER BY month,node_id
