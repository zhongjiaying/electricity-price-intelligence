-- Decompose NP15 minus SP15 differences without claiming causal attribution.
WITH paired AS (
 SELECT n.interval_start_utc,n.operating_date_pacific,
        n.lmp_usd_mwh-s.lmp_usd_mwh AS price_spread,
        n.energy_usd_mwh-s.energy_usd_mwh AS energy_spread,
        n.congestion_usd_mwh-s.congestion_usd_mwh AS congestion_spread,
        n.loss_usd_mwh-s.loss_usd_mwh AS loss_spread,
        n.ghg_usd_mwh-s.ghg_usd_mwh AS ghg_spread
 FROM prices n JOIN prices s ON n.interval_start_utc=s.interval_start_utc AND n.market_run_id=s.market_run_id
 WHERE n.node_id='TH_NP15_GEN-APND' AND s.node_id='TH_SP15_GEN-APND'
)
SELECT operating_date_pacific,count(*) AS paired_intervals,
       avg(price_spread) AS mean_spread,max(abs(price_spread)) AS max_absolute_spread,
       avg(energy_spread) AS mean_energy_spread,avg(congestion_spread) AS mean_congestion_spread,
       avg(loss_spread) AS mean_loss_spread,avg(ghg_spread) AS mean_ghg_spread
FROM paired GROUP BY operating_date_pacific ORDER BY max_absolute_spread DESC
