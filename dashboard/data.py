"""Bounded, read-only Atlas access with explicit provenance and freshness."""
from datetime import datetime, timezone
import copy
import hashlib
import json
import math
import os
from pathlib import Path
import threading
import time

from bson import json_util

NODES = {
    'TH_NP15_GEN-APND': ('NP15', 'Northern hub', 'Hub'),
    'TH_SP15_GEN-APND': ('SP15', 'Southern hub', 'Hub'),
    'TH_ZP26_GEN-APND': ('ZP26', 'Central hub', 'Hub'),
    'DLAP_PGAE-APND': ('PG&E', 'PG&E load area', 'DLAP'),
    'DLAP_SCE-APND': ('SCE', 'Southern California Edison', 'DLAP'),
    'DLAP_SDGE-APND': ('SDG&E', 'San Diego Gas & Electric', 'DLAP'),
}
PRICE_FIELDS = ('node_id', 'market_run_id', 'interval_start_utc', 'interval_end_utc',
                'observed_at_utc', 'lmp_usd_mwh', 'energy_usd_mwh',
                'congestion_usd_mwh', 'loss_usd_mwh', 'ghg_usd_mwh')
RISK_FIELDS = ('node_id', 'period_id', 'period_type', 'intervals', 'negative_intervals',
               'negative_rate', 'spike_intervals', 'spike_rate', 'mean_lmp_usd_mwh',
               'quantiles_usd_mwh', 'start_utc', 'end_utc_exclusive')
EVENT_FIELDS = ('node_id', 'event_type', 'status', 'start_utc', 'end_utc_exclusive',
                'duration_minutes', 'threshold_usd_mwh', 'peak_lmp_usd_mwh',
                'mean_lmp_usd_mwh', 'mean_congestion_usd_mwh', 'observed_at_utc')
UTC = timezone.utc


def iso(value):
    if not isinstance(value, datetime):
        raise ValueError('Expected a BSON date')
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).isoformat().replace('+00:00', 'Z')


def public_value(value):
    if isinstance(value, datetime):
        return iso(value)
    if isinstance(value, dict):
        return {k:public_value(v) for k,v in value.items()}
    if isinstance(value, (tuple,list)):
        return [public_value(v) for v in value]
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError('Non-finite field')
    return value


def checked(doc, fields):
    if doc.get('node_id') not in NODES:
        raise ValueError('Unexpected location')
    body={k:v for k,v in doc.items() if k!='payload_sha256'}
    encoded=json_util.dumps(body,json_options=json_util.CANONICAL_JSON_OPTIONS,
                            sort_keys=True,separators=(',', ':')).encode()
    if hashlib.sha256(encoded).hexdigest()!=doc.get('payload_sha256'):
        raise ValueError('Serving document checksum mismatch')
    # No credential, GCS URI, internal hash, or database identifier is exposed.
    return {k:public_value(doc[k]) for k in fields if k in doc}


def build_snapshot(prices, risks, historical, live, counts, now=None):
    now=now or datetime.now(UTC)
    p=[checked(d,PRICE_FIELDS) for d in prices]
    r=[checked(d,RISK_FIELDS) for d in risks]
    h=[checked(d,EVENT_FIELDS) for d in historical]
    l=[checked(d,EVENT_FIELDS) for d in live]
    if len({d['node_id'] for d in p})!=len(p) or len(p)>6:
        raise ValueError('Duplicate latest location')
    for d in p:
        if d.get('market_run_id')!='RTM':raise ValueError('Unexpected market')
        for key in PRICE_FIELDS[5:]:
            if not isinstance(d.get(key),(int,float)):raise ValueError('Missing price component')
        if abs(d['lmp_usd_mwh']-sum(d[k] for k in PRICE_FIELDS[6:]))>.0005:
            raise ValueError('Price components do not reconcile')
    for d in r:
        if not 0<=d['negative_rate']<=1 or not 0<=d['spike_rate']<=1:
            raise ValueError('Invalid risk rate')
    dates={d['interval_start_utc'] for d in p}
    aligned=len(p)==6 and len(dates)==1
    oldest=min(dates) if dates else None
    newest=max(dates) if dates else None
    lag=(now-datetime.fromisoformat(oldest.replace('Z','+00:00'))).total_seconds() if oldest else None
    state='fresh' if len(p)==6 and lag is not None and -300<=lag<=900 else 'delayed'
    if len(p)!=6:state='partial'
    vals=[d['lmp_usd_mwh'] for d in p]
    return {
        'schema_version':1,'fetched_at_utc':iso(now),'source':'CAISO OASIS',
        'market':'5-minute real-time market','historical_dataset':'2025 · Pacific operating calendar',
        'locations':[{'id':k,'label':v[0],'name':v[1],'kind':v[2]} for k,v in NODES.items()],
        'latest_prices':p,'risk_summaries':r,'historical_events':h,'live_events':l,
        'summary':{'locations_available':len(p),'latest_interval_start_utc':newest,
            'oldest_interval_start_utc':oldest,'aligned_interval':aligned,
            'spread_usd_mwh':max(vals)-min(vals) if aligned else None,
            'negative_locations':sum(v<0 for v in vals),'high_price_locations':sum(v>=200 for v in vals),
            'freshness':state,'source_age_seconds':lag,**counts},
        'display_limits':{'historical_events':500,'live_events':500},
        'refresh_seconds':60,'refresh_failed':False,
    }


class AtlasReader:
    def __init__(self, config):
        self.config=config
        self.mongo=None

    def read(self):
        from google.cloud import secretmanager
        from pymongo import MongoClient
        if self.mongo is None:
            value=secretmanager.SecretManagerServiceClient().access_secret_version(
                request={'name':self.config['secret_version']}).payload.data.decode()
            self.mongo=MongoClient(value,tls=True,tz_aware=True,appname='electricity-price-dashboard',
                                   serverSelectionTimeoutMS=10000,socketTimeoutMS=10000)
            del value
        db=self.mongo[self.config['database']]
        nodes={'$in':list(NODES)}
        hist={'dataset_id':'history-2025-01','event_type':'historical_spike_episode','node_id':nodes}
        live={'dataset_id':self.config['dataset_id'],'event_type':'live_high_price_interval','node_id':nodes}
        prices=list(db.latest_prices.find({'node_id':nodes,'market_run_id':'RTM'}).limit(7))
        risks=list(db.risk_summaries.find({'dataset_id':'history-2025-01','node_id':nodes}).limit(79))
        history=list(db.spike_events.find(hist).sort('peak_lmp_usd_mwh',-1).limit(500))
        events=list(db.spike_events.find(live).sort('start_utc',-1).limit(500))
        if len(risks)>78:raise ValueError('Historical scope exceeded')
        counts={'historical_events_total':db.spike_events.count_documents(hist),
                'live_events_total':db.spike_events.count_documents(live),
                'active_live_events_total':db.spike_events.count_documents({**live,'status':'active'}),
                'historical_risk_documents':len(risks)}
        result=build_snapshot(prices,risks,history,events,counts)
        result['scheduled_stop_utc']=self.config['stop_utc']
        return result


class SnapshotCache:
    def __init__(self, reader, ttl=30, clock=time.monotonic):
        self.reader,self.ttl,self.clock=reader,ttl,clock
        self.value=None
        self.next_attempt=0
        self.failed=False
        self.lock=threading.Lock()

    def get(self):
        with self.lock:
            if self.clock()>=self.next_attempt:
                try:
                    self.value=self.reader.read()
                    self.failed=False
                    self.next_attempt=self.clock()+self.ttl
                except Exception as exc:
                    # Never serialize raw MongoDB or credential exception strings.
                    print(json.dumps({'dashboard_refresh':'failed','error_type':type(exc).__name__}),flush=True)
                    self.failed=True
                    self.next_attempt=self.clock()+20
            if self.value is None:
                raise RuntimeError('Data temporarily unavailable')
            result=copy.deepcopy(self.value)
            result['refresh_failed']=self.failed
            return result


def configured_cache():
    path=Path(os.environ.get('EPI_DASHBOARD_CONFIG','/opt/epi/config/live_atlas.json'))
    return SnapshotCache(AtlasReader(json.loads(path.read_text())))
