-- Conditional aggregation instead of Spark's self-join; quality gate enforces one row per key.
WITH paired AS (
 SELECT interval_start_utc,operating_date_pacific,market_run_id,
        max(lmp_usd_mwh) FILTER (WHERE node_id='TH_NP15_GEN-APND')-
          max(lmp_usd_mwh) FILTER (WHERE node_id='TH_SP15_GEN-APND') AS price_spread,
        max(energy_usd_mwh) FILTER (WHERE node_id='TH_NP15_GEN-APND')-
          max(energy_usd_mwh) FILTER (WHERE node_id='TH_SP15_GEN-APND') AS energy_spread,
        max(congestion_usd_mwh) FILTER (WHERE node_id='TH_NP15_GEN-APND')-
          max(congestion_usd_mwh) FILTER (WHERE node_id='TH_SP15_GEN-APND') AS congestion_spread,
        max(loss_usd_mwh) FILTER (WHERE node_id='TH_NP15_GEN-APND')-
          max(loss_usd_mwh) FILTER (WHERE node_id='TH_SP15_GEN-APND') AS loss_spread,
        max(ghg_usd_mwh) FILTER (WHERE node_id='TH_NP15_GEN-APND')-
          max(ghg_usd_mwh) FILTER (WHERE node_id='TH_SP15_GEN-APND') AS ghg_spread
 FROM prices WHERE node_id IN ('TH_NP15_GEN-APND','TH_SP15_GEN-APND')
 GROUP BY interval_start_utc,operating_date_pacific,market_run_id HAVING count(*)=2
)
SELECT operating_date_pacific,count(*) AS paired_intervals,
       avg(price_spread) AS mean_spread,max(abs(price_spread)) AS max_absolute_spread,
       avg(energy_spread) AS mean_energy_spread,avg(congestion_spread) AS mean_congestion_spread,
       avg(loss_spread) AS mean_loss_spread,avg(ghg_spread) AS mean_ghg_spread
FROM paired GROUP BY operating_date_pacific ORDER BY operating_date_pacific
