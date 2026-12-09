#!/usr/bin/env python3
"""Portable CAISO/EIA batch ETL. Run with spark-submit or Dataproc PySpark.

Only PySpark is required. All dataset/report I/O uses Hadoop FileSystem, so gs://
works with Dataproc's installed GCS connector. Config is a small local JSON file
(ship it with Dataproc --files). No credentials or machine-specific paths.
"""
import argparse
import json
import math
import platform
import time
from datetime import datetime, timezone
from pathlib import Path


def uri_join(root, *parts):
    return root.rstrip('/') + '/' + '/'.join(str(p).strip('/') for p in parts)


def load_config(path):
    cfg = json.loads(Path(path).read_text())
    start = datetime.fromisoformat(cfg['analysis_start_utc'])
    end = datetime.fromisoformat(cfg['analysis_end_utc_exclusive'])
    if start.utcoffset() is None or end.utcoffset() is None or end <= start:
        raise ValueError('Analysis boundaries must be timezone-aware and increasing')
    seconds = cfg['resolution_minutes'] * 60
    if seconds != 300 or start.timestamp() % seconds or end.timestamp() % seconds:
        raise ValueError('This pipeline requires five-minute aligned RTM boundaries')
    nodes = cfg['nodes']
    if not nodes or len({n['node_id'] for n in nodes}) != len(nodes):
        raise ValueError('Configured nodes must be nonempty and unique')
    if {n['eia_ba_code'] for n in nodes} != {cfg['eia_balancing_authority']}:
        raise ValueError('Every selected node needs a verified mapping to the configured BA')
    cfg['expected_intervals_per_node'] = int((end-start).total_seconds() / seconds)
    return cfg


def build_session(master=None, shuffle_partitions=8):
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder.appName('ElectricityPriceIntelligence-Batch')
               .config('spark.sql.session.timeZone', 'UTC')
               .config('spark.sql.shuffle.partitions', str(shuffle_partitions))
               .config('spark.sql.adaptive.enabled', 'true'))
    if master:
        builder = builder.master(master)
    return builder.getOrCreate()


def hadoop_fs(spark, uri):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return path.getFileSystem(spark._jsc.hadoopConfiguration()), path


def write_json(spark, uri, value):
    fs, path = hadoop_fs(spark, uri)
    fs.mkdirs(path.getParent())
    stream = fs.create(path, False)
    try:
        stream.write(bytearray((json.dumps(value, indent=2, default=str, allow_nan=False)+'\n').encode('utf-8')))
    finally:
        stream.close()


def run(spark, cfg, input_root, output_root, check_reference=False, max_records_per_file=250000):
    from pyspark.sql import functions as F, types as T
    from pyspark import StorageLevel
    started = time.monotonic()
    fs, outpath = hadoop_fs(spark, output_root)
    if fs.exists(outpath):
        raise ValueError('Output already exists; choose a NEW run directory: '+output_root)
    # Reserving the directory prevents accidental overwrites of an earlier run.
    fs.mkdirs(outpath)
    report = {'status': 'running', 'started_utc': datetime.now(timezone.utc).isoformat(),
              'spark_version': spark.version, 'python_version': platform.python_version(),
              'master': spark.sparkContext.master, 'application_id': spark.sparkContext.applicationId,
              'input_root': input_root, 'output_root': output_root, 'checks': [],
              'config': cfg, 'tables': {}, 'metrics': {}}
    cached = []

    def cache(df):
        df.persist(StorageLevel.MEMORY_AND_DISK)
        cached.append(df)
        return df

    def check(name, condition, observed):
        item = {'name': name, 'passed': bool(condition), 'observed': observed}
        report['checks'].append(item)
        print('CHECK '+json.dumps(item, default=str), flush=True)
        if not condition:
            raise ValueError('Data quality check failed: '+name)

    def missing(df, cols):
        return df.filter(F.expr(' OR '.join('`'+c+'` IS NULL' for c in cols))).count()

    def save(df, layer, name, partitions=None):
        uri = uri_join(output_root, layer, name)
        writer = (df.write.mode('errorifexists').option('compression', 'snappy')
                  .option('maxRecordsPerFile', str(max_records_per_file)))
        if partitions:
            writer = writer.partitionBy(*partitions)
        writer.parquet(uri)
        actual = spark.read.parquet(uri)
        count = actual.count()
        check(name+'_parquet_roundtrip', count == df.count(), count)
        objfs, objpath = hadoop_fs(spark, uri)
        report['tables'][name] = {'uri': uri, 'rows': count,
                                 'bytes': int(objfs.getContentSummary(objpath).getLength()),
                                 'schema': actual.schema.jsonValue()}

    try:
        schema = T.StructType([T.StructField(c, T.StringType()) for c in cfg['schemas']['caiso']])
        raw = (spark.read.option('header', True).option('enforceSchema', False).option('mode', 'FAILFAST')
               .option('recursiveFileLookup', True).option('pathGlobFilter', '*.csv')
               .schema(schema).csv(uri_join(input_root, cfg['caiso_relative_path'])))
        c = cache(raw.select(
            F.expr('try_cast(INTERVALSTARTTIME_GMT as timestamp)').alias('interval_start_utc'),
            F.expr('try_cast(INTERVALENDTIME_GMT as timestamp)').alias('interval_end_utc'),
            F.col('NODE').alias('node_id'), F.col('MARKET_RUN_ID').alias('market_run_id'),
            F.col('LMP_TYPE').alias('component'), F.expr('try_cast(VALUE as double)').alias('price_usd_mwh')))
        raw_count = c.count()
        check('source_not_empty', raw_count > 0, raw_count)
        invalid = c.filter(
            F.col('interval_start_utc').isNull() | F.col('interval_end_utc').isNull()
            | F.col('node_id').isNull() | (F.trim('node_id') == '')
            | F.col('market_run_id').isNull() | (F.col('market_run_id') != cfg['market'])
            | F.col('component').isNull() | ~F.col('component').isin('LMP','MCE','MCC','MCL','MGHG')
            | F.col('price_usd_mwh').isNull() | F.isnan('price_usd_mwh')
            | (F.abs('price_usd_mwh') == float('inf')))
        invalid_count = invalid.count()
        if invalid_count:
            invalid.write.mode('errorifexists').parquet(uri_join(output_root, 'quarantine', 'lmp'))
        check('invalid_rows', invalid_count == 0, invalid_count)
        bad_duration = c.filter(F.col('interval_end_utc').cast('long')-F.col('interval_start_utc').cast('long') != 300).count()
        check('five_minute_duration', bad_duration == 0, bad_duration)
        bad_alignment = c.filter(F.col('interval_start_utc').cast('long') % 300 != 0).count()
        check('five_minute_alignment', bad_alignment == 0, bad_alignment)
        keys = ['interval_start_utc', 'node_id', 'market_run_id', 'component']
        conflicts = (c.groupBy(keys).agg(F.min('price_usd_mwh').alias('lo'), F.max('price_usd_mwh').alias('hi'))
                     .filter('lo != hi').count())
        check('overlap_values_agree', conflicts == 0, conflicts)
        unique = cache(c.dropDuplicates(keys))
        unique_count = unique.count()
        fact = unique.groupBy('interval_start_utc', 'interval_end_utc', 'node_id', 'market_run_id').pivot(
            'component', ['LMP','MCE','MCC','MCL','MGHG']).agg(F.first('price_usd_mwh'))
        components = {'LMP':'lmp_usd_mwh','MCE':'energy_usd_mwh','MCC':'congestion_usd_mwh','MCL':'loss_usd_mwh','MGHG':'ghg_usd_mwh'}
        for old, new in components.items():
            fact = fact.withColumnRenamed(old, new)
        node_ids = [n['node_id'] for n in cfg['nodes']]
        within_period = ((F.col('interval_start_utc') >= F.to_timestamp(F.lit(cfg['analysis_start_utc'])))
                         & (F.col('interval_start_utc') < F.to_timestamp(F.lit(cfg['analysis_end_utc_exclusive']))))
        fact = cache(fact.withColumn('coverage_cohort', F.when(F.col('node_id').isin(node_ids) & within_period,
                     cfg['panel_cohort']).otherwise(cfg['other_cohort']))
                     .withColumn('operating_date_pacific', F.to_date(F.from_utc_timestamp('interval_start_utc', cfg['analysis_timezone'])))
                     .withColumn('hour_pacific', F.hour(F.from_utc_timestamp('interval_start_utc', cfg['analysis_timezone'])))
                     .withColumn('eia_hour_end_utc', F.date_trunc('hour','interval_start_utc')+F.expr('INTERVAL 1 HOUR')))
        nf = fact.count()
        check('all_five_components_present', missing(fact, list(components.values())) == 0, missing(fact, list(components.values())))
        residual = fact.select(F.max(F.abs(F.col('lmp_usd_mwh')-F.col('energy_usd_mwh')-F.col('congestion_usd_mwh')-F.col('loss_usd_mwh')-F.col('ghg_usd_mwh')))).first()[0]
        check('component_reconciliation_tolerance', residual is not None and residual <= .0005, residual)
        check('fact_primary_key_unique', fact.select('node_id','market_run_id','interval_start_utc').distinct().count() == nf, nf)
        mapping = spark.createDataFrame([(n['node_id'], n['display_name'], n['location_type'], n['eia_ba_code']) for n in cfg['nodes']],
                                        'node_id string, display_name string, location_type string, eia_ba_code string')
        dim = cache(fact.select('node_id').distinct().join(F.broadcast(mapping), 'node_id', 'left')
                    .withColumn('display_name', F.coalesce('display_name','node_id'))
                    .withColumn('location_type', F.coalesce('location_type', F.lit('unverified')))
                    .withColumn('geography_status', F.when(F.col('eia_ba_code').isNotNull(), F.lit('California aggregate pilot')).otherwise('not verified')))
        nd = dim.count()
        check('fact_node_fk_valid', fact.join(dim,'node_id','left_anti').count() == 0, 0)
        eschema = T.StructType([T.StructField(c,T.StringType()) for c in cfg['schemas']['eia']])
        eraw = (spark.read.option('header',True).option('enforceSchema',False).option('mode','FAILFAST').schema(eschema)
                .csv(uri_join(input_root,cfg['eia_relative_path'])).filter(F.col('Balancing Authority') == cfg['eia_balancing_authority']))
        numeric = {'Demand Forecast (MW)':'demand_forecast_mw','Demand (MW)':'demand_mw','Net Generation (MW)':'net_generation_mw',
                   'Total Interchange (MW)':'total_interchange_mw','Net Generation (MW) from Solar without Integrated Battery Storage':'solar_mw',
                   'Net Generation (MW) from Wind without Integrated Battery Storage':'wind_mw','Net Generation (MW) from Natural Gas':'natural_gas_mw',
                   'Net Generation (MW) from Nuclear':'nuclear_mw','Net Generation (MW) from Hydropower Excluding Pumped Storage':'hydro_mw',
                   'Net Generation (MW) from Battery Storage':'battery_mw'}
        eia = cache(eraw.select(F.col('Balancing Authority').alias('ba_code'),
                    F.to_timestamp('UTC Time at End of Hour','MM/dd/yyyy h:mm:ss a').alias('hour_end_utc'),
                    *[F.expr('try_cast(`'+k+'` as double)').alias(v) for k,v in numeric.items()])
                    .withColumn('hour_start_utc',F.col('hour_end_utc')-F.expr('INTERVAL 1 HOUR'))
                    .withColumn('series_basis',F.lit('reported')))
        ne = eia.count()
        check('eia_source_not_empty', ne > 0, ne)
        check('eia_timestamps_valid', missing(eia,['ba_code','hour_end_utc']) == 0, missing(eia,['ba_code','hour_end_utc']))
        check('eia_primary_key_unique', eia.select('ba_code','hour_end_utc').distinct().count() == ne, ne)
        panel = cache(fact.filter(F.col('coverage_cohort') == cfg['panel_cohort']))
        np = panel.count()
        expected = cfg['expected_intervals_per_node']
        check('panel_count_from_scope', np == expected * len(node_ids), np)
        counts = panel.groupBy('node_id').agg(F.count('*').alias('rows'),F.countDistinct('interval_start_utc').alias('intervals')).collect()
        check('panel_node_completeness', len(counts) == len(node_ids) and all(r.rows == expected and r.intervals == expected for r in counts),
              [r.asDict() for r in counts])
        joined = cache(panel.join(dim.select('node_id','eia_ba_code'),'node_id').join(eia,
                       (F.col('eia_ba_code') == F.col('ba_code')) & (F.col('eia_hour_end_utc') == F.col('hour_end_utc')),'left').drop('eia_ba_code'))
        nj = joined.count()
        check('join_preserves_fact_count', nj == np, nj)
        unmatched = joined.filter(F.col('ba_code').isNull()).count()
        check('eia_join_complete', unmatched == 0, unmatched)
        nh = joined.select('hour_end_utc').distinct().count()
        null_counts = joined.select(*[F.sum(F.col(c).isNull().cast('long')).alias(c) for c in numeric.values()]).first().asDict()
        invalid_core = joined.filter(F.expr(' OR '.join(f'`{c}` IS NULL OR isnan(`{c}`) OR abs(`{c}`) = cast("Infinity" as double)' for c in ['demand_mw','net_generation_mw','solar_mw','wind_mw']))).count()
        check('core_context_valid', invalid_core == 0, null_counts)
        negative = panel.filter('lmp_usd_mwh < 0').count()
        spikes = panel.filter('lmp_usd_mwh >= 200').count()
        by_hour = panel.groupBy('hour_pacific').agg(F.count('*').alias('observations'),F.sum((F.col('lmp_usd_mwh') < 0).cast('long')).alias('negative_count'))
        by_hour = by_hour.withColumn('negative_rate',F.col('negative_count')/F.col('observations'))
        peak = by_hour.orderBy(F.desc('negative_rate'), 'hour_pacific').first()
        spread = panel.groupBy('interval_start_utc').agg(F.expr('percentile(lmp_usd_mwh, array(0.05, 0.95))').alias('quantiles'))
        spread = spread.select('interval_start_utc',(F.col('quantiles')[1]-F.col('quantiles')[0]).alias('spread_p95_p05'))
        max_spread = spread.agg(F.max('spread_p95_p05')).first()[0]
        metrics = {'raw_component_rows': raw_count, 'overlap_removed': raw_count-unique_count, 'fact_rows':nf,
                   'dim_rows':nd, 'eia_rows':ne, 'panel_rows':np, 'panel_hours':nh, 'negative_count':negative,
                   'spikes_ge_200':spikes, 'negative_peak_hour':peak.hour_pacific, 'negative_peak_hour_count':peak.negative_count,
                   'max_spread_usd_mwh':max_spread, 'battery_nulls':null_counts['battery_mw'],
                   'max_component_residual_usd_mwh':residual, 'negative_rate':negative/np}
        report['metrics'] = metrics
        report['context_null_counts'] = null_counts
        if check_reference:
            for key, expected_value in cfg['reference'].items():
                value = metrics[key]
                same = math.isclose(value, expected_value, rel_tol=0, abs_tol=1e-8) if isinstance(expected_value,float) else value == expected_value
                check('april_reference_'+key, same, {'actual':value,'expected':expected_value})
        save(fact,'silver','fact_lmp_5min',['coverage_cohort','operating_date_pacific'])
        save(dim,'silver','dim_node')
        save(eia,'silver','fact_eia_hourly')
        save(joined,'gold','mart_lmp_context',['operating_date_pacific'])
        save(by_hour,'gold','negative_by_hour')
        save(spread,'gold','interval_spread')
        report['status'] = 'passed'
        report['all_checks_passed'] = True
        write_json(spark,uri_join(output_root,'reports','metrics.json'),metrics)
    except Exception as exc:
        report['status'] = 'failed'
        report['all_checks_passed'] = False
        report['error'] = type(exc).__name__+': '+str(exc)
        raise
    finally:
        report['elapsed_seconds'] = round(time.monotonic()-started,3)
        report['completed_utc'] = datetime.now(timezone.utc).isoformat()
        write_json(spark,uri_join(output_root,'reports','validation.json'),report)
        for df in cached:
            df.unpersist()
    write_json(spark,uri_join(output_root,'RUN_SUCCESS.json'),{'application_id':report['application_id'],'completed_utc':report['completed_utc']})
    print('PIPELINE_COMPLETE '+json.dumps({'status':report['status'],'metrics':report['metrics'],'output_root':output_root}),flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config',required=True,help='Local JSON; use --files to ship to Dataproc')
    parser.add_argument('--input-root',required=True,help='Local or gs:// directory containing caiso/ and eia/')
    parser.add_argument('--output-root',required=True,help='NEW local or gs:// run directory; never overwritten')
    parser.add_argument('--master',help='Set local[2] for local tests; omit for spark-submit/Dataproc')
    parser.add_argument('--shuffle-partitions',type=int,default=8)
    parser.add_argument('--max-records-per-file',type=int,default=250000)
    parser.add_argument('--check-reference',action='store_true',help='Check this exact April snapshot against saved metrics')
    args = parser.parse_args()
    if args.shuffle_partitions < 1 or args.max_records_per_file < 1:
        parser.error('Partition and file limits must be positive')
    cfg = load_config(args.config)
    spark = build_session(args.master,args.shuffle_partitions)
    spark.sparkContext.setLogLevel('WARN')
    try:
        run(spark,cfg,args.input_root,args.output_root,args.check_reference,args.max_records_per_file)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
