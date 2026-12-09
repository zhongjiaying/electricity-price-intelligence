-- Separate contiguous five-minute spike episodes from counts of spike rows.
WITH spikes AS (
  SELECT *,lag(interval_start_utc) OVER (PARTITION BY node_id ORDER BY interval_start_utc) AS previous_spike
  FROM prices WHERE is_spike_ge_200
), marked AS (
  SELECT *,CASE WHEN unix_timestamp(interval_start_utc)-unix_timestamp(previous_spike)=300 THEN 0 ELSE 1 END AS new_episode
  FROM spikes
), numbered AS (
  SELECT *,sum(new_episode) OVER (PARTITION BY node_id ORDER BY interval_start_utc ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS episode
  FROM marked
)
SELECT node_id,episode,min(interval_start_utc) AS start_utc,max(interval_end_utc) AS end_utc,
       count(*)*5 AS duration_minutes,max(lmp_usd_mwh) AS peak_lmp,
       avg(lmp_usd_mwh) AS mean_lmp,avg(congestion_usd_mwh) AS mean_congestion
FROM numbered GROUP BY node_id,episode ORDER BY peak_lmp DESC
