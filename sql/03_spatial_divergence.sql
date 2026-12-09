-- Identify complete six-location intervals where geography matters most.
WITH spreads AS (
  SELECT interval_start_utc,count(DISTINCT node_id) AS locations,
         max(lmp_usd_mwh)-min(lmp_usd_mwh) AS max_minus_min,
         percentile(lmp_usd_mwh,0.95)-percentile(lmp_usd_mwh,0.05) AS p95_minus_p05,
         max(congestion_usd_mwh)-min(congestion_usd_mwh) AS congestion_range
  FROM prices GROUP BY interval_start_utc
)
SELECT * FROM spreads WHERE locations=6 ORDER BY max_minus_min DESC LIMIT 100
