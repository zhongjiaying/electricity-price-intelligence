SELECT node_id,count(*) AS observations,min(lmp_usd_mwh) AS min_lmp,max(lmp_usd_mwh) AS max_lmp,
 quantile_cont(lmp_usd_mwh,0.01) AS p01,quantile_cont(lmp_usd_mwh,0.05) AS p05,
 quantile_cont(lmp_usd_mwh,0.25) AS p25,quantile_cont(lmp_usd_mwh,0.50) AS p50,
 quantile_cont(lmp_usd_mwh,0.75) AS p75,quantile_cont(lmp_usd_mwh,0.95) AS p95,
 quantile_cont(lmp_usd_mwh,0.99) AS p99
FROM prices GROUP BY node_id ORDER BY node_id
