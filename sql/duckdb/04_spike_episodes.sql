-- A gaps-and-islands implementation independent of Spark's lag/cumulative-sum approach.
WITH high AS (
 SELECT *, interval_start_utc - row_number() OVER (
     PARTITION BY node_id ORDER BY interval_start_utc) * INTERVAL '5 minutes' AS island
 FROM prices WHERE lmp_usd_mwh >= 200
), grouped AS (
 SELECT node_id,min(interval_start_utc) AS start_utc,max(interval_end_utc) AS end_utc,
        count(*)*5 AS duration_minutes,max(lmp_usd_mwh) AS peak_lmp,
        avg(lmp_usd_mwh) AS mean_lmp,avg(congestion_usd_mwh) AS mean_congestion
 FROM high GROUP BY node_id,island
)
SELECT node_id,row_number() OVER (PARTITION BY node_id ORDER BY start_utc) AS episode,
       start_utc,end_utc,duration_minutes,peak_lmp,mean_lmp,mean_congestion
FROM grouped ORDER BY node_id,start_utc
