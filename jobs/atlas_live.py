"""Idempotent Atlas sink for durable, committed Spark microbatches.

Historical episodes and live five-minute events are different event types.
A revision below $200 retracts an existing live alert without deleting evidence.
"""
from datetime import datetime, timezone
import json
from pymongo import UpdateOne
from atlas_serving import normalize, seal, rank, encode, require, latest_update, verify_documents
from batch_pipeline import uri_join, hadoop_fs, write_json
from price_common import latest


def read_metadata(spark, uri):
    # Spark file sources skip underscore-prefixed files, even explicit paths.
    # Commit markers are metadata, so read them directly through Hadoop FS.
    fs, path = hadoop_fs(spark, uri)
    stream = fs.open(path)
    try:
        return json.loads(spark._jvm.org.apache.commons.io.IOUtils.toString(stream, 'UTF-8'))
    finally:
        stream.close()


def version_update(doc, fields):
    alternatives = [{'$eq': [{'$type': '$' + fields[0]}, 'missing']}]
    for i, field in enumerate(fields):
        prefix = [{'$eq': ['$' + k, {'$literal': doc[k]}]} for k in fields[:i]]
        alternatives.append({'$and': prefix + [{'$lt': ['$' + field, {'$literal': doc[field]}]}]})
    return [{'$replaceWith': {'$cond': [{'$or': alternatives}, {'$literal': doc}, '$$ROOT']}}]


def documents(rows, dataset, source):
    current = {}
    for value in rows:
        r = normalize(value)
        key = (r['node_id'], r['market_run_id'], r['interval_start_utc'])
        if key not in current or rank(r) > rank(current[key]):
            current[key] = r
    prices, events = {}, []
    for r in current.values():
        key = f"{r['market_run_id']}:{r['node_id']}"
        doc = seal({'_id': key, 'schema_version': 1, **r, 'source': source})
        if key not in prices or rank(doc) > rank(prices[key]):
            prices[key] = doc
        start = r['interval_start_utc']
        events.append(seal({'_id': f"{dataset}:{r['node_id']}:{start.isoformat()}:200",
            'schema_version': 1, 'dataset_id': dataset, 'node_id': r['node_id'],
            'market_run_id': r['market_run_id'], 'event_type': 'live_high_price_interval',
            'start_utc': start, 'interval_start_utc': start, 'end_utc_exclusive': r['interval_end_utc'],
            'duration_minutes': 5, 'threshold_usd_mwh': 200.0,
            'peak_lmp_usd_mwh': r['lmp_usd_mwh'], 'mean_lmp_usd_mwh': r['lmp_usd_mwh'],
            'mean_congestion_usd_mwh': r['congestion_usd_mwh'],
            'observed_at_utc': r['observed_at_utc'], 'event_id': r['event_id'],
            'status': 'active' if r['is_spike_ge_200'] else 'retracted', 'source': source}))
    return list(prices.values()), events


def write_and_verify(db, prices, events):
    if prices:
        db.latest_prices.bulk_write([UpdateOne({'_id': d['_id']}, latest_update(d), upsert=True)
                                     for d in prices], ordered=False)
        verify_documents(db.latest_prices, prices, allow_newer=True)
    if events:
        db.spike_events.bulk_write([UpdateOne({'_id': d['_id']},
            version_update(d, ('observed_at_utc', 'event_id')), upsert=d['status']=='active')
            for d in events], ordered=False)
        found = {d['_id']: d for d in db.spike_events.find({'_id': {'$in': [d['_id'] for d in events]}})}
        for expected in events:
            actual = found.get(expected['_id'])
            if actual is None:
                require(expected['status'] == 'retracted', 'Missing active live alert')
                continue
            require(seal(actual)['payload_sha256'] == actual['payload_sha256'], 'Alert checksum mismatch')
            require(rank(actual) >= rank(expected), 'Older alert revision')
            if rank(actual) == rank(expected):
                require(encode(actual) == encode(expected), 'Alert read-back differs')
    return {'latest_verified': len(prices),
            'high_price_candidates': sum(d['status']=='active' for d in events),
            'revision_candidates': len(events)}


class AtlasSink:
    def __init__(self, database, dataset, output_root):
        self.database, self.dataset, self.output_root = database, dataset, output_root
        self.last_receipt = None

    def __call__(self, spark, batch_id):
        root = uri_join(self.output_root, 'batches', f'batch-{batch_id:08d}')
        marker, receipt = uri_join(root, '_COMMITTED.json'), uri_join(root, '_ATLAS_COMMITTED.json')
        fs, path = hadoop_fs(spark, marker)
        if not fs.exists(path):  # Empty microbatch has no persisted prices.
            return
        _, rp = hadoop_fs(spark, receipt)
        if fs.exists(rp):
            self.last_receipt = read_metadata(spark, receipt)
            return
        m = read_metadata(spark, marker)
        require(m['status']=='committed', 'Uncommitted Spark output')
        frame = spark.read.parquet(uri_join(root, 'silver'))
        require(frame.count() == m['table_rows']['silver'], 'Committed row count mismatch')
        rows = latest(frame).limit(10001).collect()
        require(len(rows) <= 10000, 'Microbatch exceeds serving safety bound')
        source = {'uri': self.output_root, 'batch_id': int(batch_id),
                  'mode': 'continuous_spark_stream', 'committed_utc': m['completed_utc']}
        prices, events = documents([r.asDict() for r in rows], self.dataset, source)
        try:
            result = write_and_verify(self.database, prices, events)
        except Exception as exc:
            # Credentials and driver exception strings never enter Spark logs.
            raise RuntimeError('Atlas sink failed: ' + type(exc).__name__) from None
        result.update(status='passed', batch_id=int(batch_id), dataset_id=self.dataset,
                      input_rows=m['table_rows']['silver'],
                      max_event_time=m['max_event_time'],
                      completed_utc=datetime.now(timezone.utc).isoformat())
        # Cross-system writes are at least once. This marker follows BOTH verified sinks.
        write_json(spark, receipt, result)
        self.last_receipt = result
        print('ATLAS_BATCH_VERIFIED ' + json.dumps(result), flush=True)
