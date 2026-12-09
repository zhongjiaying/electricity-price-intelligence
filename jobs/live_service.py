#!/usr/bin/env python3
"""Deadline-bound CAISO collector + continuous Spark query + Atlas serving sink.

Run as one supervised service. A GCS generation lease prevents two instances
from sharing this source/checkpoint. All logs exclude secrets/driver error text.
"""
import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import json
from pathlib import Path
import signal
import sys
import threading
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'collector'))
import main as collector
from google.cloud import storage, secretmanager
from pymongo import MongoClient
from pyspark.sql import SparkSession
from atlas_live import AtlasSink
from atlas_serving import ensure_collections
from stream_prices import start_stream

UTC = timezone.utc


def active_until(value):
    result = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if result.tzinfo is None:
        raise ValueError('Stop deadline requires a timezone')
    return result.astimezone(UTC)


class Lease:
    def __init__(self, bucket, name, owner):
        self.blob, self.owner, self.generation = bucket.blob(name), owner, None

    def acquire(self):
        from google.api_core.exceptions import NotFound
        try:
            self.blob.reload()
            generation = self.blob.generation
            existing = json.loads(self.blob.download_as_bytes(if_generation_match=generation))
            if active_until(existing['expires_utc']) > datetime.now(UTC):
                raise RuntimeError('Another live service holds this checkpoint lease')
        except NotFound:
            generation = 0
        self.generation = generation
        self.renew()

    def renew(self):
        payload = {'owner': self.owner, 'expires_utc': (datetime.now(UTC)+timedelta(minutes=5)).isoformat()}
        self.blob.upload_from_string(json.dumps(payload), content_type='application/json',
                                     if_generation_match=self.generation)
        self.generation = self.blob.generation

    def release(self):
        # Retain evidence of ownership; expiration permits a later replacement.
        if self.generation is not None:
            payload = {'owner': self.owner, 'expires_utc': datetime.now(UTC).isoformat()}
            self.blob.upload_from_string(json.dumps(payload), content_type='application/json',
                                         if_generation_match=self.generation)


def run(config):
    deadline = active_until(config['stop_utc'])
    if datetime.now(UTC) >= deadline:
        print('DEADLINE_REACHED', flush=True)
        return
    # Same-VM lock plus a generation-checked cross-VM lease.
    lock = open('/tmp/epi-live-atlas.lock', 'w')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    client = storage.Client()
    bucket = client.bucket(config['bucket'])
    prefix = config['prefix'].strip('/')
    session = str(uuid.uuid4())
    lease = Lease(bucket, prefix+'/control/lease.json', session)
    lease.acquire()
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    mongo, spark, query, worker = None, None, None, None
    poll_state = {}
    sink = None
    started = datetime.now(UTC).isoformat()
    def status(state):
        report = {'state': state, 'session_id': session, 'started_utc': started,
                  'at_utc': datetime.now(UTC).isoformat(), 'stop_utc': config['stop_utc'],
                  'collector': dict(poll_state), 'atlas': sink.last_receipt if sink else None}
        if query is not None:
            report.update(query_id=str(query.id), query_run_id=str(query.runId),
                          active=query.isActive, last_progress=query.lastProgress)
        payload = json.dumps(report, default=str)
        bucket.blob(prefix+'/control/status.json').upload_from_string(payload, content_type='application/json')
        if state != 'running':
            bucket.blob(prefix+'/sessions/'+session+'-'+state+'.json').upload_from_string(
                payload, content_type='application/json', if_generation_match=0)
    def collect():
        store = collector.Store(config['bronze_root'])
        while not stop.is_set() and datetime.now(UTC) < deadline:
            tick = time.monotonic()
            now = datetime.now(UTC)
            end = now.replace(second=0,microsecond=0,minute=now.minute//5*5)
            try:
                result = collector.ingest(store,end-timedelta(hours=2),end,collector.NODES,'live',attempts=2)
                poll_state.update(status='passed',observed_at_utc=result['observed_at_utc'],
                                  max_event_time=result['max_event_time'],event_key=result['event_key'])
            except Exception as exc:
                poll_state.update(status='failed',error_type=type(exc).__name__,at_utc=datetime.now(UTC).isoformat())
            stop.wait(min(max(0,300-(time.monotonic()-tick)),max(0,(deadline-datetime.now(UTC)).total_seconds())))
    try:
        # Runtime service account reads exactly one managed secret. Never log payload.
        secret = secretmanager.SecretManagerServiceClient().access_secret_version(
            request={'name': config['secret_version']}).payload.data.decode()
        if not secret.startswith('mongodb+srv://'):
            raise ValueError('Expected Atlas SRV URI')
        mongo = MongoClient(secret, tls=True, tz_aware=True, appname='electricity-price-live',
                            serverSelectionTimeoutMS=15000,connectTimeoutMS=15000,socketTimeoutMS=30000)
        del secret
        mongo.admin.command('ping')
        database = mongo[config['database']]
        ensure_collections(database)
        database.spike_events.create_index([('event_type',1),('status',1),('start_utc',-1)],name='live_event_status')
        spark = (SparkSession.builder.appName('CAISO-Continuous-Atlas').master('local[2]')
            .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','2')
            .config('spark.ui.bindAddress','127.0.0.1').config('spark.driver.bindAddress','127.0.0.1')
            .config('spark.driver.host','127.0.0.1').config('spark.jars',config['gcs_connector'])
            .config('spark.hadoop.fs.gs.impl','com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem')
            .config('spark.hadoop.fs.AbstractFileSystem.gs.impl','com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS')
            .getOrCreate())
        spark.sparkContext.setLogLevel('WARN')
        # Empty prefix must exist for Spark's file source before the first poll.
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
            spark._jvm.java.net.URI(config['input_root']), spark._jsc.hadoopConfiguration())
        fs.mkdirs(spark._jvm.org.apache.hadoop.fs.Path(config['input_root']))
        sink = AtlasSink(database,config['dataset_id'],config['output_root'])
        query = start_stream(spark,config['input_root'],config['output_root'],config['checkpoint'],after_commit=sink)
        status('started')
        worker = threading.Thread(target=collect,name='caiso-poll',daemon=True)
        worker.start()  # First and subsequent acquisitions occur AFTER Spark starts.
        while not stop.wait(30) and datetime.now(UTC) < deadline:
            lease.renew()
            if not query.isActive or not worker.is_alive():
                raise RuntimeError('Query or collector stopped unexpectedly')
            status('running')
    finally:
        stop.set()
        if worker is not None: worker.join(timeout=10)
        if query is not None and query.isActive: query.stop()
        try: status('stopped')
        finally:
            if spark is not None: spark.stop()
            if mongo is not None: mongo.close()
            lease.release()
            lock.close()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config',type=Path,required=True)
    args=p.parse_args()
    try:
        run(json.loads(args.config.read_text()))
    except Exception as exc:
        print(json.dumps({'status':'failed','error_type':type(exc).__name__}),flush=True)
        return 1
    return 0

if __name__=='__main__':sys.exit(main())
