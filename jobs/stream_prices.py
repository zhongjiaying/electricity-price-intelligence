"""True Spark Structured Streaming over continuously arriving GCS observation files.

Each foreachBatch transaction is visible only when _COMMITTED.json exists.
The checkpoint persists file offsets, event-time dedup state and batch IDs.
"""
import argparse
from datetime import datetime, timezone
import json
import uuid
from batch_pipeline import build_session, hadoop_fs, write_json, uri_join
from price_common import schema, invalid_rows, latest, enrich, interval_snapshots
from pyspark.sql import functions as F

def commit_batch(df, batch_id, output_root):
    spark=df.sparkSession
    root=uri_join(output_root,'batches',f'batch-{batch_id:08d}')
    marker=uri_join(root,'_COMMITTED.json')
    fs,path=hadoop_fs(spark,marker)
    if fs.exists(path):
        print('BATCH_ALREADY_COMMITTED '+str(batch_id),flush=True)
        return
    df.persist()
    try:
        count=df.count()
        if not count:
            return
        invalid=invalid_rows(df)
        invalid_count=invalid.count()
        if invalid_count:
            invalid.write.mode('overwrite').parquet(uri_join(root,'quarantine'))
            raise ValueError(f'Batch {batch_id}: {invalid_count} invalid rows')
        silver=enrich(df.dropDuplicates(['event_id']))
        current=latest(silver)
        alerts=current.filter('is_negative OR is_spike_ge_200')
        snapshots=interval_snapshots(current)
        counts={}
        # A retry may replace only an uncommitted batch, never a committed batch.
        for name,table in [('silver',silver),('gold_alerts',alerts),('gold_interval_snapshots',snapshots)]:
            path=uri_join(root,name)
            table.write.mode('overwrite').option('compression','snappy').parquet(path)
            counts[name]=spark.read.parquet(path).count()
            if counts[name] != table.count():
                raise ValueError('Parquet round-trip mismatch: '+name)
        bounds=df.select(F.date_format(F.min('interval_start_utc'),"yyyy-MM-dd'T'HH:mm:ss'Z'").alias('lo'),
                         F.date_format(F.max('interval_start_utc'),"yyyy-MM-dd'T'HH:mm:ss'Z'").alias('hi')).first()
        report={'batch_id':int(batch_id),'status':'committed','input_rows_after_stateful_dedup':count,
                'table_rows':counts,'completed_utc':datetime.now(timezone.utc).isoformat(),
                'min_event_time':bounds.lo,'max_event_time':bounds.hi}
        write_json(spark,marker,report)
        print('STREAM_BATCH_COMMITTED '+json.dumps(report),flush=True)
    finally:
        df.unpersist()

def start_stream(spark,input_root,output_root,checkpoint,available_now=False,after_commit=None):
    contract={'source':input_root,'sink':output_root,'schema_version':1,'watermark':'2 hours'}
    contract_path=uri_join(checkpoint,'contract.json')
    fs,path=hadoop_fs(spark,contract_path)
    if fs.exists(path):
        existing=json.loads('\n'.join(r.value for r in spark.read.text(contract_path).collect()))
        if existing!=contract:
            raise ValueError('Checkpoint belongs to a different source/sink/schema')
    else:
        write_json(spark,contract_path,contract)
    events=(spark.readStream.schema(schema()).option('mode','FAILFAST')
        .option('maxFilesPerTrigger',4).json(input_root)
        .withWatermark('interval_start_utc','2 hours')
        .dropDuplicates(['event_id','interval_start_utc']))
    def publish(df, batch_id):
        commit_batch(df, batch_id, output_root)
        if after_commit is not None:
            after_commit(spark, batch_id)
    writer=(events.writeStream.queryName('caiso_live_prices').outputMode('append')
        .option('checkpointLocation',checkpoint)
        .foreachBatch(publish))
    return writer.trigger(availableNow=True).start() if available_now else writer.trigger(processingTime='30 seconds').start()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input-root',required=True)
    p.add_argument('--output-root',required=True)
    p.add_argument('--checkpoint',required=True)
    p.add_argument('--duration-seconds',type=int,default=1200)
    p.add_argument('--available-now',action='store_true',help='Drain backlog only; not evidence of a live stream')
    a=p.parse_args()
    if a.duration_seconds<1:p.error('Duration must be positive')
    spark=build_session()
    spark.sparkContext.setLogLevel('WARN')
    q=None
    try:
        q=start_stream(spark,a.input_root,a.output_root,a.checkpoint,a.available_now)
        if a.available_now:q.awaitTermination()
        else:
            q.awaitTermination(a.duration_seconds)
            q.stop()
        if q.exception():raise q.exception()
        report={'status':'finished','mode':'backlog' if a.available_now else 'live',
                'query_id':str(q.id),'query_run_id':str(q.runId),'application_id':spark.sparkContext.applicationId,
                'spark_version':spark.version,'checkpoint':a.checkpoint,'input_root':a.input_root,
                'output_root':a.output_root,'completed_utc':datetime.now(timezone.utc).isoformat(),
                'recent_progress':q.recentProgress}
        write_json(spark,uri_join(a.output_root,'sessions',str(uuid.uuid4())+'.json'),report)
        print('STREAM_SESSION_COMPLETE '+json.dumps(report),flush=True)
    finally:
        if q is not None and q.isActive:q.stop()
        spark.stop()

if __name__=='__main__':main()
