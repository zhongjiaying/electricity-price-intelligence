"""Shared typed price contract for historical and streaming observations."""
from pyspark.sql import functions as F, types as T, Window

NODES = ['TH_NP15_GEN-APND','TH_SP15_GEN-APND','TH_ZP26_GEN-APND',
         'DLAP_PGAE-APND','DLAP_SCE-APND','DLAP_SDGE-APND']
PRICES = ['lmp_usd_mwh','energy_usd_mwh','congestion_usd_mwh','loss_usd_mwh','ghg_usd_mwh']
KEY = ['node_id','market_run_id','interval_start_utc']

def schema():
    return T.StructType([T.StructField(c,T.StringType()) for c in ['event_id','node_id','market_run_id']]
        + [T.StructField(c,T.TimestampType()) for c in ['interval_start_utc','interval_end_utc','observed_at_utc']]
        + [T.StructField(c,T.DoubleType()) for c in PRICES])

def invalid_rows(df):
    bad = F.lit(False)
    for c in df.columns:
        bad = bad | F.col(c).isNull()
    for c in PRICES:
        bad = bad | F.isnan(c) | (F.abs(F.col(c)) == float('inf'))
    bad = (bad | ~F.col('event_id').rlike('^[0-9a-f]{64}$') | ~F.col('node_id').isin(NODES)
        | (F.col('market_run_id')!='RTM')
        | (F.col('interval_end_utc').cast('long')-F.col('interval_start_utc').cast('long') != 300)
        | (F.col('interval_start_utc').cast('long') % 300 != 0)
        | (F.abs(F.col('lmp_usd_mwh')-F.col('energy_usd_mwh')-F.col('congestion_usd_mwh')
                 -F.col('loss_usd_mwh')-F.col('ghg_usd_mwh')) > .0005))
    return df.filter(bad)

def latest(df):
    window=Window.partitionBy(*KEY).orderBy(F.desc('observed_at_utc'),F.desc('event_id'))
    return df.withColumn('_rank',F.row_number().over(window)).filter('_rank=1').drop('_rank')

def enrich(df):
    return (df.withColumn('operating_date_pacific',F.to_date(F.from_utc_timestamp('interval_start_utc','America/Los_Angeles')))
        .withColumn('hour_pacific',F.hour(F.from_utc_timestamp('interval_start_utc','America/Los_Angeles')))
        .withColumn('is_negative',F.col('lmp_usd_mwh')<0)
        .withColumn('is_spike_ge_200',F.col('lmp_usd_mwh')>=200))

def interval_snapshots(df):
    # Only full six-location snapshots. Partial correction batches are not spreads.
    return (df.groupBy('interval_start_utc').agg(F.countDistinct('node_id').alias('node_count'),
        F.min('lmp_usd_mwh').alias('min_lmp'),F.max('lmp_usd_mwh').alias('max_lmp'),
        F.max('observed_at_utc').alias('observed_at_utc'))
        .filter('node_count=6').withColumn('max_minus_min_usd_mwh',F.col('max_lmp')-F.col('min_lmp')))
