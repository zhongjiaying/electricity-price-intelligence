"""Live serving semantics and a real Spark retry across a failed Atlas callback."""
from datetime import datetime,timedelta,timezone
from pathlib import Path
import sys,tempfile,json,unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'jobs'))
from atlas_live import documents,version_update
from atlas_serving import rank
from price_common import NODES

class LiveDocumentsTests(unittest.TestCase):
    def row(self,t,price,event='a',observed=None):
        return dict(node_id=NODES[0],market_run_id='RTM',event_id=event*64,
                    interval_start_utc=t,interval_end_utc=t+timedelta(minutes=5),
                    observed_at_utc=observed or t,lmp_usd_mwh=price,energy_usd_mwh=price,
                    congestion_usd_mwh=0.,loss_usd_mwh=0.,ghg_usd_mwh=0.,
                    is_negative=price<0,is_spike_ge_200=price>=200)
    def test_late_older_price_does_not_regress_latest(self):
        t=datetime(2026,12,9,tzinfo=timezone.utc)
        rows=[self.row(t,10.),self.row(t-timedelta(minutes=5),500.,'b',t+timedelta(minutes=20))]
        prices,events=documents(rows,'live-test',{'batch_id':0})
        self.assertEqual(prices[0]['lmp_usd_mwh'],10.)
        self.assertEqual(sum(e['status']=='active' for e in events),1)
        self.assertEqual(events[1]['event_type'],'live_high_price_interval')
    def test_revision_retracts_same_alert_identity(self):
        t=datetime(2026,12,9,tzinfo=timezone.utc)
        first=self.row(t,250.)
        revised=self.row(t,100.,'b',t+timedelta(minutes=10))
        _,old=documents([first],'live-test',{})
        prices,new=documents([first,revised],'live-test',{})
        self.assertEqual(len(new),1)
        self.assertEqual(old[0]['_id'],new[0]['_id'])
        self.assertEqual(new[0]['status'],'retracted')
        self.assertGreater(rank(new[0]),rank(old[0]))
        _,reverse=documents([revised,first],'live-test',{})
        self.assertEqual(new,reverse)
        self.assertEqual(new[0]['duration_minutes'],5)
    def test_threshold_and_deterministic_retry(self):
        t=datetime(2026,12,9,tzinfo=timezone.utc)
        rows=[self.row(t,200.)]
        a=documents(rows,'live-test',{'batch_id':2});b=documents(rows,'live-test',{'batch_id':2})
        self.assertEqual(a,b);self.assertEqual(a[1][0]['status'],'active')
        p=version_update(a[1][0],('observed_at_utc','event_id'))
        self.assertEqual(p[0]['$replaceWith']['$cond'][1],{'$literal':a[1][0]})

class RetryIntegrationTests(unittest.TestCase):
    def test_committed_batch_is_republished_after_sink_failure(self):
        from batch_pipeline import build_session
        from stream_prices import start_stream
        spark=build_session('local[2]',2);spark.sparkContext.setLogLevel('ERROR')
        try:
            with tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp);source=root/'input';source.mkdir()
                t=datetime(2026,12,9,tzinfo=timezone.utc)
                row=LiveDocumentsTests().row(t,250.)
                for key in ['is_negative','is_spike_ge_200']:row.pop(key)
                for key in ['interval_start_utc','interval_end_utc','observed_at_utc']:row[key]=row[key].isoformat()
                (source/'first.json').write_text(json.dumps(row)+'\n')
                output,cp=str(root/'output'),str(root/'checkpoint')
                calls=[]
                def failed(spark,batch):
                    calls.append(batch)
                    raise RuntimeError('INJECTED_ATLAS_UNAVAILABLE')
                q=start_stream(spark,str(source),output,cp,True,failed)
                with self.assertRaises(Exception):q.awaitTermination(90)
                marker=root/'output/batches/batch-00000000/_COMMITTED.json'
                original=marker.read_bytes();self.assertEqual(calls,[0])
                def success(spark,batch):
                    self.assertEqual(marker.read_bytes(),original)
                    calls.append(batch)
                    from atlas_live import AtlasSink
                    from unittest.mock import patch
                    sink=AtlasSink(None,'retry-test',output)
                    with patch('atlas_live.write_and_verify',return_value={'latest_verified':1}) as write:
                        sink(spark,batch)
                        self.assertEqual(write.call_count,1)
                        self.assertEqual(sink.last_receipt['input_rows'],1)
                        # Hidden receipt is read directly; rerunning never republishes.
                        sink(spark,batch)
                        self.assertEqual(write.call_count,1)
                q=start_stream(spark,str(source),output,cp,True,success);q.awaitTermination(90)
                self.assertFalse(q.isActive);self.assertEqual(calls,[0,0])
                self.assertEqual(marker.read_bytes(),original)
        finally:spark.stop()

if __name__=='__main__':unittest.main()
