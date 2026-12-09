"""Official CAISO ingestion: resumable historical windows and bounded live polling.

Bronze retains the ZIP and a lossless five-component observation per price key.
No market values are invented. A content-derived event ID preserves revisions.
"""
import argparse
import csv
import hashlib
import io
import json
import math
import os
from pathlib import Path
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode
from urllib.request import Request, urlopen
import zipfile

NODES = ['TH_NP15_GEN-APND','TH_SP15_GEN-APND','TH_ZP26_GEN-APND',
         'DLAP_PGAE-APND','DLAP_SCE-APND','DLAP_SDGE-APND']
COMPONENTS = {'LMP':'lmp_usd_mwh','MCE':'energy_usd_mwh',
              'MCC':'congestion_usd_mwh','MCL':'loss_usd_mwh','MGHG':'ghg_usd_mwh'}

def utc(value):
    d = datetime.fromisoformat(value.replace('Z','+00:00'))
    if d.utcoffset() is None:
        raise ValueError('Timestamp must include a timezone')
    return d.astimezone(timezone.utc)

def iso(d):
    return d.astimezone(timezone.utc).isoformat()

def digest(data):
    return hashlib.sha256(data).hexdigest()

def encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()

def windows(start, end, hours):
    if end <= start or hours <= 0 or hours > 31*24:
        raise ValueError('Window must be positive and at most 31 days')
    if start.timestamp() % 300 or end.timestamp() % 300:
        raise ValueError('Bounds must align to five-minute intervals')
    while start < end:
        stop = min(start + timedelta(hours=hours), end)
        yield start, stop
        start = stop

def source_url(start, end, nodes):
    p = {'queryname':'PRC_INTVL_LMP','startdatetime':start.strftime('%Y%m%dT%H:%M-0000'),
         'enddatetime':end.strftime('%Y%m%dT%H:%M-0000'), 'version':'2',
         'resultformat':'6','market_run_id':'RTM'}
    p.update({'node':','.join(nodes)} if nodes else {'grp_type':'ALL'})
    return 'https://oasis.caiso.com/oasisapi/SingleZip?' + urlencode(p)

def normalize(data, start, end, nodes, observed_at, require_complete=False):
    grouped = {}
    source_rows = 0
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        if not archive.namelist() or archive.testzip():
            raise ValueError('Empty or corrupt source ZIP')
        if sum(x.file_size for x in archive.infolist()) > 512*1024*1024:
            raise ValueError('Source window too large; reduce chunk size')
        for name in archive.namelist():
            if not name.lower().endswith('.csv'):
                raise ValueError('OASIS returned an error or no-data response: '+archive.read(name)[:1000].decode(errors='replace'))
            rows = csv.DictReader(io.TextIOWrapper(archive.open(name), encoding='utf-8-sig'))
            required = {'NODE','VALUE','LMP_TYPE','INTERVALSTARTTIME_GMT','INTERVALENDTIME_GMT','MARKET_RUN_ID'}
            if not required <= set(rows.fieldnames or []):
                raise ValueError('Unexpected CAISO columns')
            for row in rows:
                source_rows += 1
                dt, stop = utc(row['INTERVALSTARTTIME_GMT']), utc(row['INTERVALENDTIME_GMT'])
                if not start <= dt < end:
                    continue
                node, market, comp = row['NODE'], row['MARKET_RUN_ID'], row['LMP_TYPE']
                value = float(row['VALUE'])
                if (not node or market != 'RTM' or comp not in COMPONENTS or not math.isfinite(value)
                    or (stop-dt).total_seconds() != 300 or dt.timestamp() % 300
                    or (nodes is not None and node not in nodes)):
                    raise ValueError('Invalid price, interval, market or node')
                key = (node, iso(dt), iso(stop), market)
                components = grouped.setdefault(key, {})
                if comp in components and components[comp] != value:
                    raise ValueError('Conflicting values within one source response')
                components[comp] = value
    result = []
    for (node, dt, stop, market), comps in sorted(grouped.items()):
        if set(comps) != set(COMPONENTS):
            raise ValueError('Incomplete price components')
        if abs(comps['LMP']-sum(comps[c] for c in ['MCE','MCC','MCL','MGHG'])) > .0005:
            raise ValueError('Price components fail reconciliation')
        event = {'node_id':node,'interval_start_utc':dt,'interval_end_utc':stop,'market_run_id':market,
                 **{COMPONENTS[c]:v for c,v in comps.items()}}
        event['event_id'] = digest(encode(event))
        event['observed_at_utc'] = iso(observed_at)
        result.append(event)
    if not result:
        raise ValueError('No valid observations in requested window')
    expected = int((end-start).total_seconds()/300)*len(nodes) if nodes else None
    if require_complete and expected is not None and len(result) != expected:
        raise ValueError(f'Incomplete historical window: {len(result)} observations, expected {expected}')
    return result, source_rows

class Store:
    def __init__(self, root):
        self.root = root.rstrip('/')
        if root.startswith('gs://'):
            from google.cloud import storage
            bucket, _, prefix = root[5:].partition('/')
            self.bucket = storage.Client().bucket(bucket)
            self.prefix = prefix.rstrip('/')
        else:
            self.bucket = None
            Path(root).mkdir(parents=True, exist_ok=True)

    def blob(self, key):
        return self.bucket.blob(self.prefix+'/'+key)

    def exists(self, key):
        return self.blob(key).exists() if self.bucket else (Path(self.root)/key).exists()

    def put(self, key, data, content_type='application/json'):
        # Immutable uploads. Retrying a source window never replaces prior evidence.
        if self.bucket:
            from google.api_core.exceptions import PreconditionFailed
            try:
                self.blob(key).upload_from_string(data, content_type=content_type, if_generation_match=0)
            except PreconditionFailed:
                return False
        else:
            p = Path(self.root)/key
            p.parent.mkdir(parents=True, exist_ok=True)
            try:
                with p.open('xb') as f:
                    f.write(data)
            except FileExistsError:
                return False
        return True

def fetch(url):
    request = Request(url, headers={'User-Agent':'ElectricityPriceIntelligence/1.0 (academic project)'})
    with urlopen(request, timeout=240) as response:
        data = response.read(128*1024*1024+1)
    if len(data) > 128*1024*1024:
        raise ValueError('ZIP download exceeds limit; reduce window')
    return data

def ingest(store, start, end, nodes, mode, attempts=4):
    scope = 'six-aggregates' if nodes == NODES else digest(encode(nodes))[:12]
    window_id = f'{scope}-{start:%Y%m%dT%H%M}-{end:%Y%m%dT%H%M}'
    marker = f'manifests/{window_id}.json'
    if mode == 'history' and store.exists(marker):
        print(json.dumps({'status':'resumed_skip','window':window_id}), flush=True)
        return {'status':'resumed_skip','window':window_id}
    url = source_url(start, end, nodes)
    for attempt in range(attempts):
        observed = datetime.now(timezone.utc)
        try:
            data = fetch(url)
            events, source_rows = normalize(data,start,end,nodes,observed,mode=='history')
            snapshot = digest(encode([e['event_id'] for e in events]))
            raw_key = f'raw/{window_id}/{digest(data)}.zip'
            event_key = f'events/{window_id}-{snapshot}.json'
            store.put(raw_key, data, 'application/zip')
            published = store.put(event_key, b'\n'.join(encode(e) for e in events)+b'\n','application/x-ndjson')
            report = {'status':'published','mode':mode,'window':window_id,'start_utc':iso(start),
                      'end_utc_exclusive':iso(end),'observed_at_utc':iso(observed),'source_url':url,
                      'source_rows':source_rows,'observations':len(events),'nodes':len({e['node_id'] for e in events}),
                      'max_event_time':max(e['interval_start_utc'] for e in events),
                      'source_lag_seconds':(observed-utc(max(e['interval_end_utc'] for e in events))).total_seconds(),
                      'raw_key':raw_key,'raw_sha256':digest(data),'event_key':event_key,'new_event_object':published}
            # History marker is the checkpoint: only written after raw and events exist.
            if mode != 'history':
                marker = f'manifests/{window_id}-{observed:%Y%m%dT%H%M%S%f}.json'
            store.put(marker, encode(report))
            print(json.dumps(report), flush=True)
            return report
        except Exception as exc:
            failure = {'status':'retry','window':window_id,'attempt':attempt+1,'error':str(exc),'at_utc':iso(observed)}
            print(json.dumps(failure), flush=True)
            store.put(f'failures/{window_id}-{observed:%Y%m%dT%H%M%S%f}.json',encode(failure))
            if attempt+1 == attempts:
                raise
            time.sleep(min(20*(2**attempt),80))

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--mode',choices=['history','live'],default=os.getenv('MODE','live'))
    p.add_argument('--root',default=os.getenv('BRONZE_ROOT'))
    p.add_argument('--start',default=os.getenv('START_UTC','2025-01-01T08:00:00+00:00'))
    p.add_argument('--end',default=os.getenv('END_UTC','2026-01-01T08:00:00+00:00'))
    p.add_argument('--chunk-hours',type=int,default=int(os.getenv('CHUNK_HOURS','168')))
    p.add_argument('--polls',type=int,default=int(os.getenv('POLLS','6')))
    p.add_argument('--period-seconds',type=int,default=int(os.getenv('PERIOD_SECONDS','300')))
    p.add_argument('--lookback-minutes',type=int,default=120)
    p.add_argument('--all-nodes',action='store_true',help='Explicit opt-in; history chunks limited to one hour')
    args=p.parse_args()
    if not args.root or args.polls < 1 or args.period_seconds < 300 or args.lookback_minutes < 5:
        p.error('Root required; polls >=1; period >=300 seconds; lookback >=5 minutes')
    store=Store(args.root)
    nodes=None if args.all_nodes else NODES
    if args.mode=='history':
        if args.all_nodes and args.chunk_hours > 1:
            p.error('All-market windows must be at most one hour')
        for start,end in windows(utc(args.start),utc(args.end),args.chunk_hours):
            ingest(store,start,end,nodes,'history')
            time.sleep(5)
    else:
        failures=0
        for i in range(args.polls):
            tick=time.monotonic()
            now=datetime.now(timezone.utc)
            end=now.replace(second=0,microsecond=0,minute=now.minute//5*5)
            try:
                ingest(store,end-timedelta(minutes=args.lookback_minutes),end,nodes,'live')
            except Exception:
                failures+=1
            if i+1<args.polls:
                time.sleep(max(0,args.period_seconds-(time.monotonic()-tick)))
        if failures:
            raise SystemExit(f'{failures} live polls failed; inspect immutable failure reports')
    print(json.dumps({'status':'collection_complete','mode':args.mode}),flush=True)

if __name__=='__main__':
    main()
