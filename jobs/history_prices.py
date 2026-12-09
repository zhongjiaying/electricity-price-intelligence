"""Validate a complete six-location year and execute the five repository queries."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import functions as F, types as T
from batch_pipeline import build_session, hadoop_fs, write_json, uri_join
from price_common import schema, invalid_rows, latest, enrich, NODES, KEY

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input-root',required=True)
    p.add_argument('--output-root',required=True)
    p.add_argument('--start',default='2025-01-01T08:00:00+00:00')
    p.add_argument('--end',default='2026-01-01T08:00:00+00:00')
    a=p.parse_args()
    start,end=datetime.fromisoformat(a.start),datetime.fromisoformat(a.end)
    if start.utcoffset() is None or end.utcoffset() is None or end<=start:
        p.error('Timezone-aware increasing bounds required')
    expected_intervals=int((end-start).total_seconds()/300)
    spark=build_session()
    spark.sparkContext.setLogLevel('WARN')
    report={'status':'running','application_id':spark.sparkContext.applicationId,'spark_version':spark.version,
            'started_utc':datetime.now(timezone.utc).isoformat(),'checks':[],'tables':{}}
    def check(name,actual,expected):
        passed=actual==expected
        report['checks'].append({'name':name,'actual':actual,'expected':expected,'passed':passed})
        if not passed:raise ValueError(f'{name}: {actual} != {expected}')
    try:
        fs,path=hadoop_fs(spark,a.output_root)
        if fs.exists(path):raise ValueError('Choose a new output root')
        raw=spark.read.schema(schema()).option('mode','FAILFAST').json(a.input_root).cache()
        check('invalid_rows',invalid_rows(raw).count(),0)
        # Validate the time range before checking per-node coverage; never hide gaps.
        check('out_of_range_rows',raw.filter((F.col('interval_start_utc')<F.lit(a.start).cast('timestamp')) |
              (F.col('interval_start_utc')>=F.lit(a.end).cast('timestamp'))).count(),0)
        prices=enrich(latest(raw.dropDuplicates(['event_id']))).cache()
        count=prices.count()
        check('year_rows',count,expected_intervals*len(NODES))
        check('primary_key_count',prices.select(*KEY).distinct().count(),count)
        counts={r.node_id:r['count'] for r in prices.groupBy('node_id').count().collect()}
        check('per_node_coverage',counts,{n:expected_intervals for n in NODES})
        report['source_observations']=raw.count()
        report['price_rows']=count
        report['period']={'start_utc':a.start,'end_utc_exclusive':a.end}
        report['scope']='Six California aggregate locations, not all physical nodes'
        target=uri_join(a.output_root,'silver','prices')
        prices.write.mode('errorifexists').partitionBy('operating_date_pacific').parquet(target)
        check('silver_roundtrip',spark.read.parquet(target).count(),count)
        prices.createOrReplaceTempView('prices')
        for name in ['01_monthly_risk','02_hourly_negative','03_spatial_divergence','04_spike_episodes','05_hub_spreads']:
            query=Path(name+'.sql').read_text()
            table=spark.sql(query).cache()
            expected=table.count()
            target=uri_join(a.output_root,'gold',name)
            table.write.mode('errorifexists').parquet(target)
            actual=spark.read.parquet(target).count()
            check(name+'_roundtrip',actual,expected)
            # Serialize timestamps in Spark's UTC session, not the Python host's
            # local timezone (collect() returns naive local datetime objects).
            preview=table.select(*[
                F.date_format(field.name,"yyyy-MM-dd'T'HH:mm:ss'Z'").alias(field.name)
                if isinstance(field.dataType,T.TimestampType) else F.col(field.name)
                for field in table.schema.fields])
            report['tables'][name]={'rows':actual,'uri':target,'sample':[r.asDict(recursive=True) for r in preview.limit(5).collect()]}
            table.unpersist()
        report['status']='passed'
        report['all_checks_passed']=True
    except Exception as exc:
        report.update(status='failed',all_checks_passed=False,error=str(exc))
        raise
    finally:
        report['completed_utc']=datetime.now(timezone.utc).isoformat()
        # Do not replace evidence from an existing output directory.
        fs,rp=hadoop_fs(spark,uri_join(a.output_root,'reports','validation.json'))
        if not fs.exists(rp):write_json(spark,str(rp),report)
        spark.stop()
    # Job report itself is the success marker; DONE must also be checked.
    print('HISTORY_COMPLETE '+json.dumps(report,default=str),flush=True)

if __name__=='__main__':main()
