#!/usr/bin/env python3
"""Prepare verified Spark outputs for Atlas, then publish with read-back checks.

No credentials are accepted as command-line arguments or written to reports.
Preparation is offline; publication is a separate explicit command.
"""
import argparse
from collections import defaultdict
from datetime import date, datetime, timezone
import getpass
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys
from zoneinfo import ZoneInfo

from bson import json_util
import duckdb
from pymongo import MongoClient, UpdateOne

UTC = timezone.utc
PACIFIC = ZoneInfo('America/Los_Angeles')
COLLECTIONS = ('latest_prices', 'risk_summaries', 'spike_events')
NODES = {'TH_NP15_GEN-APND', 'TH_SP15_GEN-APND', 'TH_ZP26_GEN-APND',
         'DLAP_PGAE-APND', 'DLAP_SCE-APND', 'DLAP_SDGE-APND'}
DATASET = 'history-2025-01'


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def utc(value):
    # These source Parquet columns are explicitly UTC despite naive storage.
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    value = value.astimezone(UTC)
    return value.replace(microsecond=value.microsecond // 1000 * 1000)


def normalize(value):
    if isinstance(value, datetime):
        return utc(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: normalize(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [normalize(v) for v in value]
    if isinstance(value, float):
        require(math.isfinite(value), 'Non-finite value')
    return value


def encode(value):
    return json_util.dumps(normalize(value), json_options=json_util.CANONICAL_JSON_OPTIONS,
                           sort_keys=True, separators=(',', ':')).encode()


def seal(doc):
    doc = normalize(doc)
    doc['payload_sha256'] = sha(encode({k: v for k, v in doc.items() if k != 'payload_sha256'}))
    return doc


def rank(doc):
    return (utc(doc['interval_start_utc']), utc(doc['observed_at_utc']), doc['event_id'])


def records(connection, sql, params=None):
    q = connection.execute(sql, params or [])
    columns = [c[0] for c in q.description]
    return [dict(zip(columns, row)) for row in q.fetchall()]


def period_bounds(period):
    year = int(period[:4])
    month = int(period[5:]) if len(period) == 7 else 1
    start = datetime(year, month, 1, tzinfo=PACIFIC)
    if len(period) == 4 or month == 12:
        end = datetime(year + 1, 1, 1, tzinfo=PACIFIC)
    else:
        end = datetime(year, month + 1, 1, tzinfo=PACIFIC)
    return utc(start), utc(end)


def risk_doc(node, period, intervals, negative, spikes, mean, quantiles, source):
    start, end = period_bounds(period)
    require(intervals > 0 and 0 <= negative <= intervals and 0 <= spikes <= intervals,
            'Invalid risk counts')
    return seal({'_id': f'{DATASET}:{node}:{period}', 'schema_version': 1,
                 'dataset_id': DATASET, 'node_id': node, 'market_run_id': 'RTM',
                 'period_type': 'month' if len(period) == 7 else 'year', 'period_id': period,
                 'start_utc': start, 'end_utc_exclusive': end, 'timezone': 'America/Los_Angeles',
                 'intervals': intervals, 'negative_intervals': negative, 'spike_intervals': spikes,
                 'negative_rate': negative / intervals, 'spike_rate': spikes / intervals,
                 'spike_threshold_usd_mwh': 200.0, 'mean_lmp_usd_mwh': mean,
                 'quantiles_usd_mwh': quantiles, 'source': source})


def build_risks(monthly, quantiles, source):
    docs, by_node = [], defaultdict(list)
    for r in monthly:
        by_node[r['node_id']].append(r)
        docs.append(risk_doc(r['node_id'], r['month'], r['intervals'], r['negative_intervals'],
                             r['spike_intervals'], r['mean_lmp'],
                             dict(zip(('p05', 'p50', 'p95'), r['price_quantiles'])), source))
    for node, rows in sorted(by_node.items()):
        require({r['month'] for r in rows} == {f'2025-{m:02}' for m in range(1, 13)}
                and len(rows) == 12, 'Missing or duplicate months')
        count = sum(r['intervals'] for r in rows)
        q = quantiles[node]
        require(q['observations'] == count, 'Annual quantile population mismatch')
        docs.append(risk_doc(node, '2025', count, sum(r['negative_intervals'] for r in rows),
                             sum(r['spike_intervals'] for r in rows),
                             sum(r['mean_lmp'] * r['intervals'] for r in rows) / count,
                             {k: q[k] for k in ('p01', 'p05', 'p25', 'p50', 'p75', 'p95', 'p99')}, source))
    return docs


def load_latest(root, source_uri):
    con = duckdb.connect()
    latest, batches, inputs = {}, [], []
    for marker in sorted(root.glob('batches/batch-*/_COMMITTED.json')):
        m = json.loads(marker.read_text())
        require(m['status'] == 'committed', 'Invalid commit marker')
        files = sorted((marker.parent / 'silver').rglob('*.parquet'))
        count = m['table_rows']['silver']
        require(bool(files) or count == 0, 'Committed silver files missing')
        rows = records(con, 'SELECT * FROM read_parquet(?, hive_partitioning=false)',
                       [[str(f) for f in files]]) if files else []
        require(len(rows) == count, 'Committed silver row count mismatch')
        for r in rows:
            r = normalize(r)
            require(r['node_id'] in NODES and r['market_run_id'] == 'RTM', 'Unexpected price scope')
            require((r['interval_end_utc'] - r['interval_start_utc']).total_seconds() == 300,
                    'Invalid price interval')
            component_sum = sum(r[f'{k}_usd_mwh'] for k in ('energy', 'congestion', 'loss', 'ghg'))
            require(abs(r['lmp_usd_mwh'] - component_sum) <= 0.011, 'Price components do not reconcile')
            require(r['is_negative'] == (r['lmp_usd_mwh'] < 0)
                    and r['is_spike_ge_200'] == (r['lmp_usd_mwh'] >= 200), 'Invalid price flags')
            key = f"{r['market_run_id']}:{r['node_id']}"
            doc = seal({'_id': key, 'schema_version': 1, **r,
                        'source': {'uri': source_uri, 'batch_id': m['batch_id'],
                                   'mode': 'bounded_stream_snapshot',
                                   'committed_utc': utc(m['completed_utc'])}})
            if key not in latest or rank(doc) > rank(latest[key]):
                latest[key] = doc
        batches.append({'batch_id': m['batch_id'], 'silver_rows': count})
        inputs.extend({'path': f.relative_to(root).as_posix(), 'sha256': sha(f.read_bytes())}
                      for f in [marker, *files])
    con.close()
    require(set(d['node_id'] for d in latest.values()) == NODES, 'Six locations required')
    return [latest[k] for k in sorted(latest)], batches, inputs


def prepare(args):
    evidence = json.loads((args.verified_results / 'verification.json').read_text())
    require(evidence['status'] == 'passed' and evidence['all_checks_passed'], 'Unverified history')
    require(evidence['year'] == 2025, 'Wrong history year')
    manifest = json.loads((args.verified_results / 'file_manifest.json').read_text())
    db = args.verified_results / 'analysis.duckdb'
    expected = next(x['sha256'] for x in manifest['files'] if x['path'] == 'analysis.duckdb')
    require(sha(db.read_bytes()) == expected, 'Verified database checksum mismatch')
    source = {'dataset_id': DATASET, 'uri': evidence['source_uri'],
              'analysis_sha256': expected, 'spark_duckdb_reconciled': True}
    con = duckdb.connect(str(db), read_only=True)
    monthly = records(con, 'SELECT * FROM s_01_monthly_risk ORDER BY node_id, month')
    quantiles = {r['node_id']: r for r in records(con, 'SELECT * FROM s_06_price_quantiles')}
    risks = build_risks(monthly, quantiles, source)
    events = []
    for r in records(con, 'SELECT * FROM s_04_spike_episodes ORDER BY node_id, start_utc'):
        start, end = utc(r['start_utc']), utc(r['end_utc'])
        require((end - start).total_seconds() / 60 == r['duration_minutes']
                and r['peak_lmp'] >= 200, 'Invalid historical episode')
        events.append(seal({'_id': f"{DATASET}:{r['node_id']}:{start.isoformat()}:200",
                            'schema_version': 1, 'dataset_id': DATASET, 'node_id': r['node_id'],
                            'market_run_id': 'RTM', 'event_type': 'historical_spike_episode',
                            'start_utc': start, 'end_utc_exclusive': end,
                            'duration_minutes': r['duration_minutes'], 'threshold_usd_mwh': 200.0,
                            'peak_lmp_usd_mwh': r['peak_lmp'], 'mean_lmp_usd_mwh': r['mean_lmp'],
                            'mean_congestion_usd_mwh': r['mean_congestion'], 'source': source}))
    con.close()
    latest, batches, inputs = load_latest(args.live_root, args.live_source_uri)
    data = dict(zip(COLLECTIONS, (latest, risks, events)))
    require([len(data[c]) for c in COLLECTIONS] == [6, 78, 117], 'Unexpected initial population')
    require(sum(d['intervals'] for d in risks if d['period_type'] == 'year') == 630720,
            'Unexpected historical coverage')
    args.output.mkdir(parents=True, exist_ok=False)
    files = {}
    for name, docs in data.items():
        require(len({d['_id'] for d in docs}) == len(docs), 'Duplicate document IDs')
        blob = b'\n'.join(encode(d) for d in docs) + b'\n'
        (args.output / f'{name}.jsonl').write_bytes(blob)
        files[name] = {'count': len(docs), 'sha256': sha(blob)}
    report = {'status': 'prepared_not_uploaded', 'created_utc': datetime.now(UTC).isoformat(),
              'collections': files, 'live_batches': batches, 'live_source_files': inputs,
              'latest_interval_start_utc': max(rank(d)[0] for d in latest).isoformat(),
              'history': source, 'scope': 'Six aggregate locations; not all CAISO nodes',
              'note': 'Last committed bounded stream snapshot; not continuously updating Atlas.'}
    (args.output / 'manifest.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({k: report[k] for k in ('status', 'collections', 'latest_interval_start_utc')}, indent=2))


def latest_update(doc):
    # Atomic lexicographic ordering: older event time can never overwrite newer prices.
    fields = ('interval_start_utc', 'observed_at_utc', 'event_id')
    alternatives = [{'$eq': [{'$type': '$interval_start_utc'}, 'missing']}]
    for i, field in enumerate(fields):
        comparisons = [{'$eq': ['$' + k, {'$literal': doc[k]}]} for k in fields[:i]]
        comparisons.append({'$lt': ['$' + field, {'$literal': doc[field]}]})
        alternatives.append({'$and': comparisons})
    return [{'$replaceWith': {'$cond': [{'$or': alternatives}, {'$literal': doc}, '$$ROOT']}}]


def load_package(path):
    manifest = json.loads((path / 'manifest.json').read_text())
    require(set(manifest['collections']) == set(COLLECTIONS), 'Unexpected collections')
    data = {}
    for name in COLLECTIONS:
        blob = (path / f'{name}.jsonl').read_bytes()
        require(sha(blob) == manifest['collections'][name]['sha256'], 'Package checksum mismatch')
        docs = [json_util.loads(line, json_options=json_util.JSONOptions(tz_aware=True)) for line in blob.splitlines() if line]
        require(len(docs) == manifest['collections'][name]['count'] > 0, 'Invalid document count')
        require(len({d['_id'] for d in docs}) == len(docs), 'Duplicate IDs')
        for d in docs:
            require(d['payload_sha256'] == seal(d)['payload_sha256'], 'Document checksum mismatch')
        data[name] = docs
    return manifest, data


def ensure_collections(db):
    types = {
        'latest_prices': {'interval_start_utc': 'date', 'observed_at_utc': 'date',
                          'event_id': 'string', 'lmp_usd_mwh': 'double'},
        'risk_summaries': {'dataset_id': 'string', 'period_type': 'string', 'period_id': 'string',
                           'negative_rate': 'double', 'spike_rate': 'double'},
        'spike_events': {'dataset_id': 'string', 'start_utc': 'date', 'end_utc_exclusive': 'date',
                        'peak_lmp_usd_mwh': 'double'}}
    existing = set(db.list_collection_names())
    for name, fields in types.items():
        if name not in existing:
            fields = {'_id': 'string', 'node_id': 'string', 'payload_sha256': 'string', **fields}
            db.create_collection(name, validator={'$jsonSchema': {'bsonType': 'object',
                                 'required': list(fields),
                                 'properties': {k: {'bsonType': v} for k, v in fields.items()}}})
    db.latest_prices.create_index([('node_id', 1), ('market_run_id', 1)], unique=True, name='node_market')
    db.latest_prices.create_index('interval_start_utc', name='latest_interval')
    db.risk_summaries.create_index([('dataset_id', 1), ('node_id', 1), ('period_type', 1),
                                  ('period_id', 1)], unique=True, name='risk_period')
    db.risk_summaries.create_index([('period_id', 1), ('negative_rate', -1)], name='negative_risk')
    db.spike_events.create_index([('dataset_id', 1), ('node_id', 1), ('start_utc', 1),
                                 ('threshold_usd_mwh', 1)], unique=True, name='episode_identity')
    db.spike_events.create_index([('peak_lmp_usd_mwh', -1), ('start_utc', -1)], name='highest_events')


def verify_documents(collection, docs, allow_newer=False):
    found = {d['_id']: d for d in collection.find({'_id': {'$in': [d['_id'] for d in docs]}})}
    require(len(found) == len(docs), 'Atlas read-back count mismatch')
    newer = 0
    for expected in docs:
        actual = found[expected['_id']]
        require(actual.get('payload_sha256') == seal(actual)['payload_sha256'], 'Atlas content hash mismatch')
        if allow_newer and rank(actual) > rank(expected):
            newer += 1
        else:
            require(encode(actual) == encode(expected), 'Atlas read-back differs from package')
    return newer


def publish(args):
    require(re.fullmatch(r'[A-Za-z][A-Za-z0-9_]{0,62}', args.database), 'Invalid database name')
    require(not args.report.exists(), 'Refusing to overwrite import evidence')
    manifest, data = load_package(args.package)
    uri = os.environ.get('MONGODB_URI') or getpass.getpass('Atlas URI (hidden; not saved): ')
    require(uri.startswith('mongodb+srv://'), 'Use the Atlas SRV connection URI')
    with MongoClient(uri, appname='electricity-price-serving', tls=True, tz_aware=True,
                     serverSelectionTimeoutMS=15000, connectTimeoutMS=15000,
                     socketTimeoutMS=30000) as client:
        client.admin.command('ping')
        db = client[args.database]
        ensure_collections(db)
        report = {'status': 'running', 'database': args.database, 'collections': {},
                  'package_sha256': sha((args.package / 'manifest.json').read_bytes()),
                  'source_latest_interval_start_utc': manifest['latest_interval_start_utc']}
        for name, docs in data.items():
            collection = db[name]
            operations = [UpdateOne({'_id': d['_id']}, latest_update(d) if name == 'latest_prices'
                                    else {'$setOnInsert': d}, upsert=True) for d in docs]
            first = collection.bulk_write(operations, ordered=False)
            newer = verify_documents(collection, docs, name == 'latest_prices')
            second = collection.bulk_write(operations, ordered=False)
            verify_documents(collection, docs, name == 'latest_prices')
            require(second.upserted_count == 0 and second.modified_count == 0,
                    'Repeat import was not idempotent; check concurrent writers')
            report['collections'][name] = {'verified_documents': len(docs), 'newer_existing': newer,
                                           'inserted': first.upserted_count, 'modified': first.modified_count,
                                           'repeat_inserted': second.upserted_count,
                                           'repeat_modified': second.modified_count,
                                           'indexes': sorted(collection.index_information())}
        report.update(status='passed', completed_utc=datetime.now(UTC).isoformat(),
                      server_version=client.server_info()['version'])
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    p = sub.add_parser('prepare')
    p.add_argument('--verified-results', type=Path, required=True)
    p.add_argument('--live-root', type=Path, required=True)
    p.add_argument('--live-source-uri', required=True)
    p.add_argument('--output', type=Path, required=True)
    p = sub.add_parser('publish')
    p.add_argument('--package', type=Path, required=True)
    p.add_argument('--database', default='electricity_price_intelligence')
    p.add_argument('--report', type=Path, required=True)
    args = parser.parse_args()
    try:
        (prepare if args.command == 'prepare' else publish)(args)
    except Exception as exc:
        # Driver exception text may contain connection metadata. Never print it.
        print(json.dumps({'status': 'failed', 'error_type': type(exc).__name__,
                          'code': getattr(exc, 'code', None),
                          'hint': 'Check input validation, Atlas access list, credentials and indexes.'}), file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
