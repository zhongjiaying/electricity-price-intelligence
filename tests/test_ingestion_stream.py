import csv
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile
from datetime import datetime,timedelta,timezone

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'jobs'))
spec=importlib.util.spec_from_file_location('collector',ROOT/'collector/main.py')
c=importlib.util.module_from_spec(spec)
spec.loader.exec_module(c)

def source_zip(start,prices=None,missing=False):
    prices=prices or [10]*6
    output=io.StringIO()
    fields=['NODE','VALUE','LMP_TYPE','INTERVALSTARTTIME_GMT','INTERVALENDTIME_GMT','MARKET_RUN_ID']
    writer=csv.DictWriter(output,fieldnames=fields);writer.writeheader()
    for i,node in enumerate(c.NODES):
        for component in ['LMP','MCE','MCC','MCL','MGHG']:
            if missing and i==0 and component=='MGHG':continue
            writer.writerow({'NODE':node,'VALUE':prices[i] if component in ['LMP','MCE'] else 0,
                'LMP_TYPE':component,'INTERVALSTARTTIME_GMT':c.iso(start),
                'INTERVALENDTIME_GMT':c.iso(start+timedelta(minutes=5)),'MARKET_RUN_ID':'RTM'})
    buf=io.BytesIO()
    with zipfile.ZipFile(buf,'w',zipfile.ZIP_DEFLATED) as z:z.writestr('source.csv',output.getvalue())
    return buf.getvalue()

class IngestionTests(unittest.TestCase):
    def setUp(self):self.start=datetime(2025,3,9,9,55,tzinfo=timezone.utc)
    def events(self,prices=None):
        return c.normalize(source_zip(self.start,prices),self.start,self.start+timedelta(minutes=5),c.NODES,self.start,True)[0]
    def test_year_windows_and_dst(self):
        ws=list(c.windows(c.utc('2025-01-01T08:00:00Z'),c.utc('2026-01-01T08:00:00Z'),168))
        self.assertEqual(len(ws),53)
        self.assertEqual(sum((b-a).total_seconds()/300*6 for a,b in ws),630720)
        self.assertTrue(all(ws[i][1]==ws[i+1][0] for i in range(len(ws)-1)))
        with self.assertRaises(ValueError):c.utc('2025-01-01')
    def test_revision_ids_and_missing_components(self):
        original=self.events();revision=self.events([-20,10,10,10,10,10])
        old={e['node_id']:e['event_id'] for e in original}
        new={e['node_id']:e['event_id'] for e in revision}
        self.assertEqual(sum(old[n]!=new[n] for n in old),1)
        with self.assertRaises(ValueError):
            c.normalize(source_zip(self.start,missing=True),self.start,self.start+timedelta(minutes=5),c.NODES,self.start,True)
        with self.assertRaises(ValueError):self.events([float('nan')]*6)
    def test_failed_publish_is_resumable(self):
        with tempfile.TemporaryDirectory() as tmp:
            store=c.Store(tmp);put=store.put
            def fail_events(key,*args,**kwargs):
                if key.startswith('events/'):raise OSError('simulated upload interruption')
                return put(key,*args,**kwargs)
            with patch.object(c,'fetch',return_value=source_zip(self.start)):
                with patch.object(store,'put',side_effect=fail_events):
                    with self.assertRaises(OSError):c.ingest(store,self.start,self.start+timedelta(minutes=5),c.NODES,'history',1)
                self.assertFalse(list(Path(tmp).glob('manifests/*')))
                c.ingest(store,self.start,self.start+timedelta(minutes=5),c.NODES,'history',1)
            with patch.object(c,'fetch',side_effect=AssertionError('must not download committed window')):
                self.assertEqual(c.ingest(store,self.start,self.start+timedelta(minutes=5),c.NODES,'history')['status'],'resumed_skip')
            self.assertEqual(len(list(Path(tmp).glob('events/*'))),1)

class StreamingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from batch_pipeline import build_session
        cls.spark=build_session('local[4]',2)
        cls.spark.sparkContext.setLogLevel('ERROR')
    @classmethod
    def tearDownClass(cls):cls.spark.stop()
    def test_checkpoint_restart_revision_and_queries(self):
        from stream_prices import start_stream,commit_batch
        from price_common import latest
        start=datetime(2025,3,9,9,55,tzinfo=timezone.utc)
        first=c.normalize(source_zip(start,[-20,250,10,10,10,10]),start,start+timedelta(minutes=5),c.NODES,start,True)[0]
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);source=root/'input';source.mkdir()
            output=str(root/'output');checkpoint=str(root/'checkpoint')
            def publish(name,rows):
                (source/name).write_text(''.join(json.dumps(r)+'\n' for r in rows))
            publish('first.json',first)
            q=start_stream(self.spark,str(source),output,checkpoint,True);qid=str(q.id);q.awaitTermination(90)
            self.assertFalse(q.isActive)
            correction=dict(first[0]);correction.update(lmp_usd_mwh=-30,energy_usd_mwh=-30,event_id='a'*64,
                observed_at_utc=c.iso(start+timedelta(minutes=10)))
            nxt=start+timedelta(minutes=5)
            nextrows=c.normalize(source_zip(nxt,[-20,250,10,10,10,10]),nxt,nxt+timedelta(minutes=5),c.NODES,nxt,True)[0]
            publish('second.json',first+[correction]+nextrows)
            q=start_stream(self.spark,str(source),output,checkpoint,True);q.awaitTermination(90)
            self.assertFalse(q.isActive);self.assertEqual(str(q.id),qid)
            paths=[str(p/'silver') for p in (root/'output/batches').iterdir() if (p/'_COMMITTED.json').exists()]
            allrows=self.spark.read.parquet(*paths)
            self.assertEqual(allrows.count(),13)
            self.assertEqual(allrows.select('event_id').distinct().count(),13)
            current=latest(allrows);self.assertEqual(current.count(),12)
            self.assertEqual(current.filter("event_id='"+'a'*64+"'").count(),1)
            current.createOrReplaceTempView('prices')
            for p in sorted((ROOT/'sql').glob('*.sql')):
                answer=self.spark.sql(p.read_text())
                self.assertGreater(answer.count(),0,p.name)
                if p.name.startswith('04_'):
                    self.assertEqual(answer.first().duration_minutes,10)
            # Replaying an already committed sink batch changes nothing.
            marker=root/'output/batches/batch-00000000/_COMMITTED.json';before=marker.read_bytes()
            self.assertEqual(json.loads(before)['min_event_time'],'2025-03-09T09:55:00Z')
            commit_batch(allrows,0,output);self.assertEqual(marker.read_bytes(),before)
            with self.assertRaises(ValueError):start_stream(self.spark,str(source),output+'-other',checkpoint,True)

if __name__=='__main__':unittest.main()
