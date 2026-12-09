#!/usr/bin/env python3
"""Read-only, stable-snapshot reconciliation of committed Spark data and Atlas."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import time

import duckdb
from google.cloud import storage, secretmanager
from pymongo import MongoClient

sys.path.insert(0, '/opt/epi/jobs')
from atlas_live import documents
from atlas_serving import encode, normalize, rank, seal


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def fingerprint(docs):
    return hashlib.sha256('\n'.join(d['_id']+':'+d['payload_sha256']
        for d in sorted(docs, key=lambda d:d['_id'])).encode()).hexdigest()


def verify(config, output, baseline_path):
    client = storage.Client()
    bucket = client.bucket(config['bucket'])
    prefix = config['prefix'].strip('/')
    secret = secretmanager.SecretManagerServiceClient().access_secret_version(
        request={'name':config['secret_version']})
    secret_version = secret.name
    mongo = MongoClient(secret.payload.data.decode(), tls=True, tz_aware=True,
                        serverSelectionTimeoutMS=15000, socketTimeoutMS=30000)
    del secret
    db = mongo[config['database']]
    def read(name):
        return json.loads(bucket.blob(name).download_as_bytes())
    def inventory():
        return sorted((b.name, b.generation) for b in client.list_blobs(
            bucket, prefix=prefix+'/batches/') if b.name.endswith('/_ATLAS_COMMITTED.json'))
    try:
        for attempt in range(3):
            before = inventory()
            check(before, 'No verified Atlas microbatch yet')
            expected_prices, expected_events, ever_active = {}, {}, set()
            rows_total, batches, files = 0, [], []
            with tempfile.TemporaryDirectory() as tmp:
                con = duckdb.connect()
                con.execute("SET TimeZone='UTC'")
                for name, generation in before:
                    receipt = read(name)
                    root = name.rsplit('/',1)[0]
                    marker = read(root+'/_COMMITTED.json')
                    check(receipt['status']=='passed' and marker['status']=='committed', 'Invalid commit status')
                    check(receipt['batch_id']==marker['batch_id'], 'Batch ID mismatch')
                    paths = []
                    for b in client.list_blobs(bucket, prefix=root+'/silver/'):
                        if not b.name.endswith('.parquet'): continue
                        path = Path(tmp)/('part-'+str(len(files))+'.parquet')
                        b.download_to_filename(str(path),if_generation_match=b.generation,checksum='auto')
                        files.append({'name':b.name,'generation':b.generation,'md5':b.md5_hash,
                                      'sha256':hashlib.sha256(path.read_bytes()).hexdigest()})
                        paths.append(str(path))
                    check(paths, 'No Silver parquet files')
                    con.read_parquet(paths).create_view('silver', replace=True)
                    count = con.execute('SELECT count(*) FROM silver').fetchone()[0]
                    check(count==marker['table_rows']['silver'], 'Silver row-count mismatch')
                    rows_total += count
                    q=con.execute('''SELECT * EXCLUDE(rn) FROM (SELECT *,row_number() OVER
                        (PARTITION BY node_id,market_run_id,interval_start_utc
                         ORDER BY observed_at_utc DESC,event_id DESC) rn FROM silver) WHERE rn=1''')
                    rows=[dict(zip([d[0] for d in q.description],r)) for r in q.fetchall()]
                    source={'uri':config['output_root'],'batch_id':marker['batch_id'],
                            'mode':'continuous_spark_stream','committed_utc':marker['completed_utc']}
                    prices, events=documents(rows,config['dataset_id'],source)
                    for doc in prices:
                        old=expected_prices.get(doc['_id'])
                        if old is None or rank(doc)>rank(old):expected_prices[doc['_id']]=doc
                    for doc in events:
                        if doc['status']=='active':ever_active.add(doc['_id'])
                        old=expected_events.get(doc['_id'])
                        if old is None or rank(doc)>rank(old):expected_events[doc['_id']]=doc
                    batches.append(receipt)
                con.close()
            actual_prices=list(db.latest_prices.find())
            actual_events=list(db.spike_events.find({'dataset_id':config['dataset_id']}))
            after=inventory()
            published_ids={b['batch_id'] for b in batches}
            if before!=after or any(d.get('source',{}).get('batch_id') not in published_ids for d in actual_prices):
                if attempt==2:raise RuntimeError('Concurrent commit; retry verification')
                time.sleep(1)
                continue
            expected_events={k:v for k,v in expected_events.items() if k in ever_active}
            for name,expected,actual in [('latest_prices',expected_prices,actual_prices),
                                         ('live_spike_events',expected_events,actual_events)]:
                check(set(expected)=={d['_id'] for d in actual},name+' identities differ')
                for doc in actual:
                    check(seal(doc)['payload_sha256']==doc['payload_sha256'],name+' invalid payload hash')
                    check(encode(doc)==encode(expected[doc['_id']]),name+' differs from committed Spark data')
            check(len(actual_prices)==6,'Expected six latest prices')
            risks=list(db.risk_summaries.find())
            history=list(db.spike_events.find({'dataset_id':'history-2025-01'}))
            for doc in risks+history:
                check(seal(doc)['payload_sha256']==doc['payload_sha256'],'Historical document hash mismatch')
            baseline=json.loads(baseline_path.read_text())
            check(len(risks)==78 and fingerprint(risks)==baseline['risk_summaries'],'Historical risks changed')
            check(len(history)==117 and fingerprint(history)==baseline['spike_events'],'Historical events changed')
            state=read(prefix+'/control/status.json')
            check(state['state']=='running' and state['active'],'Continuous query not active')
            sessions=[read(b.name) for b in client.list_blobs(bucket,prefix=prefix+'/sessions/') if b.name.endswith('-started.json')]
            started=min(s['at_utc'] for s in sessions)
            bronze=config['bronze_root'].split('/',3)[3]
            manifests=[read(b.name) for b in client.list_blobs(bucket,prefix=bronze+'/manifests/') if b.name.endswith('.json')]
            arrivals=[m for m in manifests if m['observed_at_utc']>started and m['new_event_object']]
            report={'status':'passed','verified_utc':datetime.now(timezone.utc).isoformat(),
                'secret_version_used':secret_version,'query_started_utc':started,
                'query_id':state['query_id'],'query_active':state['active'],
                'verified_batches':batches,'spark_silver_rows':rows_total,
                'new_source_arrivals_after_start':len(arrivals),
                'latest_prices_verified':len(actual_prices),'live_events_verified':len(actual_events),
                'active_live_events':sum(d['status']=='active' for d in actual_events),
                'historical_risk_documents_unchanged':len(risks),'historical_events_unchanged':len(history),
                'latest_prices':[{'node_id':d['node_id'],'lmp_usd_mwh':d['lmp_usd_mwh'],
                    'interval_start_utc':d['interval_start_utc'].isoformat(),
                    'source_batch':d['source']['batch_id']} for d in sorted(actual_prices,key=lambda d:d['node_id'])],
                'source_files':files,'stop_utc':config['stop_utc'],
                'note':'Exact full-document comparison against committed Spark rows; DuckDB independently chooses latest interval revisions. No synthetic production writes.'}
            output.write_text(json.dumps(report,indent=2)+'\n')
            print(json.dumps({k:v for k,v in report.items() if k not in ['source_files','verified_batches']}))
            print('VERIFIED_BATCH_TIMES',json.dumps([(b['batch_id'],b['max_event_time']) for b in batches]))
            return
    finally:
        mongo.close()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config',type=Path,default=Path('/opt/epi/config/live_atlas.json'))
    p.add_argument('--output',type=Path,required=True)
    p.add_argument('--baseline-hashes',type=Path,required=True)
    a=p.parse_args()
    try:
        check(not a.output.exists(),'Refusing to overwrite verification report')
        verify(json.loads(a.config.read_text()),a.output,a.baseline_hashes)
    except Exception as exc:
        print('VERIFICATION_FAILED '+type(exc).__name__,file=sys.stderr)
        if isinstance(exc,AssertionError):print(str(exc),file=sys.stderr)
        sys.exit(1)
