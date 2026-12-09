"""Read-only serving correctness and failure semantics (synthetic test data)."""
import copy
from datetime import datetime, timezone, timedelta
import hashlib
import unittest
from bson import json_util
from dashboard.data import NODES, build_snapshot, SnapshotCache
from dashboard.app import create_app
NOW=datetime(2026,12,9,6,10,tzinfo=timezone.utc)
def seal(d):
    d.pop('payload_sha256',None)
    d['payload_sha256']=hashlib.sha256(json_util.dumps(d,json_options=json_util.CANONICAL_JSON_OPTIONS,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    return d
def prices():
    return [seal({'_id':node,'node_id':node,'market_run_id':'RTM','interval_start_utc':NOW-timedelta(minutes=5),
                 'interval_end_utc':NOW,'observed_at_utc':NOW,'lmp_usd_mwh':v,'energy_usd_mwh':v-10,
                 'congestion_usd_mwh':5.,'loss_usd_mwh':2.,'ghg_usd_mwh':3.,
                 'source':{'uri':'gs://private/internal'}}) for node,v in zip(NODES,[-10.,20.,30.,40.,200.,210.])]
def snapshot(p=None,now=NOW):return build_snapshot(prices() if p is None else p,[],[],[],{},now)
class Reader:
    def __init__(self):self.calls=0;self.fail=False
    def read(self):
        self.calls+=1
        if self.fail:raise ValueError('SECRET must never reach a client')
        return snapshot()
class DashboardTests(unittest.TestCase):
    def test_exact_values_and_public_projection(self):
        s=snapshot();self.assertEqual(s['summary']['spread_usd_mwh'],220)
        self.assertEqual(s['summary']['negative_locations'],1);self.assertEqual(s['summary']['high_price_locations'],2)
        self.assertEqual(s['latest_prices'][4]['lmp_usd_mwh'],200)
        self.assertNotIn('payload_sha256',str(s));self.assertNotIn('gs://',str(s));self.assertNotIn('_id',s['latest_prices'][0])
    def test_stale_and_partial(self):
        self.assertEqual(snapshot(now=NOW+timedelta(hours=1))['summary']['freshness'],'delayed')
        s=snapshot(prices()[:5]);self.assertEqual(s['summary']['freshness'],'partial');self.assertIsNone(s['summary']['spread_usd_mwh'])
    def test_misaligned_spread_withheld(self):
        p=prices();p[0]['interval_start_utc']-=timedelta(minutes=5);seal(p[0]);self.assertIsNone(snapshot(p)['summary']['spread_usd_mwh'])
    def test_corruption_rejected(self):
        p=prices();p[0]['lmp_usd_mwh']=999
        with self.assertRaisesRegex(ValueError,'checksum'):snapshot(p)
    def test_components_rejected_even_with_valid_hash(self):
        p=prices();p[0]['lmp_usd_mwh']=999;seal(p[0])
        with self.assertRaisesRegex(ValueError,'reconcile'):snapshot(p)
    def test_duplicate_location_rejected(self):
        with self.assertRaisesRegex(ValueError,'Duplicate'):snapshot(prices()[:5]+prices()[:1])
    def test_cache_and_failure_preserve_timestamp(self):
        clock=[0];r=Reader();c=SnapshotCache(r,clock=lambda:clock[0]);first=c.get();c.get();self.assertEqual(r.calls,1)
        r.fail=True;clock[0]=31;cached=c.get();self.assertTrue(cached['refresh_failed']);self.assertEqual(first['fetched_at_utc'],cached['fetched_at_utc'])
        cached['latest_prices'].clear();self.assertEqual(len(c.get()['latest_prices']),6)
    def test_api_get_only_and_no_credential_error(self):
        r=Reader();client=create_app(SnapshotCache(r)).test_client()
        self.assertEqual(client.get('/api/snapshot').status_code,200)
        self.assertEqual(client.post('/api/snapshot').status_code,405)
        self.assertEqual(client.get('/api/other').status_code,404)
        r=Reader();r.fail=True;response=create_app(SnapshotCache(r)).test_client().get('/api/snapshot')
        self.assertEqual(response.status_code,503);self.assertNotIn('SECRET',response.text)
    def test_security_headers_and_assets(self):
        c=create_app(SnapshotCache(Reader())).test_client()
        self.assertEqual(c.get('/').status_code,200);self.assertEqual(c.get('/assets/app.js').status_code,200)
        self.assertEqual(c.get('/api/snapshot').headers['Cache-Control'],'no-store')
        self.assertIn("object-src 'none'",c.get('/').headers['Content-Security-Policy'])
if __name__=='__main__':unittest.main()
