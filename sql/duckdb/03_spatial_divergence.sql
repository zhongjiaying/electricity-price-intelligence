-- Compute all intervals independently. Verification handles ties at Spark's top-100 cutoff.
SELECT interval_start_utc,count(DISTINCT node_id) AS locations,
       max(lmp_usd_mwh)-min(lmp_usd_mwh) AS max_minus_min,
       quantile_cont(lmp_usd_mwh,0.95)-quantile_cont(lmp_usd_mwh,0.05) AS p95_minus_p05,
       max(congestion_usd_mwh)-min(congestion_usd_mwh) AS congestion_range
FROM prices GROUP BY interval_start_utc HAVING count(DISTINCT node_id)=6
ORDER BY max_minus_min DESC,interval_start_utc
