import copy,json,sys,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'jobs'))
from ai_explain import build_packet,validate,verify_source,canonical,sha,LIMITATION
ROOT=Path(__file__).resolve().parents[1]
SOURCE=ROOT/'inputs/verified_sources.json'
if not SOURCE.exists():SOURCE=ROOT/'validation/ai_verified_sources.json'
class ExplanationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sources=json.loads(SOURCE.read_text());cls.packet=build_packet(cls.sources)
        classes=['EXTREME_EPISODE','EXTREME_EPISODE','NEGATIVE_PATTERN','SPATIAL_DIVERGENCE','LONG_UPPER_TAIL']
        cls.good={'packet_sha256':cls.packet['packet_sha256'],'explanations':[{'case_id':c['case_id'],'scope':copy.deepcopy(c['scope']),'classification':label,'facts':copy.deepcopy(c['facts']),'limitation':LIMITATION} for c,label in zip(cls.packet['cases'],classes)]}
    def mutate(self,fn):
        bad=copy.deepcopy(self.good);fn(bad)
        with self.assertRaises(ValueError):validate(self.packet,bad)
    def test_verified_real_evidence_renders(self):
        r=validate(self.packet,self.good);self.assertEqual(r['case_count'],5);self.assertEqual(r['facts_verified'],17)
        self.assertIn('1240.46 USD/MWh',r['explanations'][0]['explanation'])
    def test_wrong_number(self):self.mutate(lambda r:r['explanations'][0]['facts'][0].update(value='124.05'))
    def test_wrong_sign(self):self.mutate(lambda r:r['explanations'][3]['facts'][1].update(value='-56.11'))
    def test_wrong_units(self):self.mutate(lambda r:r['explanations'][2]['facts'][0].update(unit='USD/MWh'))
    def test_correct_number_wrong_source(self):self.mutate(lambda r:r['explanations'][0]['facts'][0].update(source_id='event_zp26'))
    def test_wrong_source_hash(self):self.mutate(lambda r:r['explanations'][0]['facts'][0].update(source_sha256='0'*64))
    def test_wrong_metric_binding(self):self.mutate(lambda r:r['explanations'][0]['facts'][0].update(label='Annual mean LMP'))
    def test_wrong_date_and_node(self):self.mutate(lambda r:r['explanations'][0]['scope'].update(node_id='TH_SP15_GEN-APND',start_utc='2025-04-24T17:05:00+00:00'))
    def test_period_confusion(self):self.mutate(lambda r:r['explanations'][2]['scope'].update(period_id='2025'))
    def test_unsupported_cause_rejected(self):self.mutate(lambda r:r['explanations'][0].update(explanation='A transmission failure caused this event.'))
    def test_wrong_classification(self):self.mutate(lambda r:r['explanations'][2].update(classification='NO_ELEVATED_NEGATIVE_PATTERN'))
    def test_missing_limitation(self):self.mutate(lambda r:r['explanations'][0].update(limitation=''))
    def test_duplicate_case(self):self.mutate(lambda r:r['explanations'].__setitem__(1,copy.deepcopy(r['explanations'][0])))
    def test_duplicate_fact(self):self.mutate(lambda r:r['explanations'][0]['facts'].__setitem__(1,copy.deepcopy(r['explanations'][0]['facts'][0])))
    def test_wrong_packet(self):self.mutate(lambda r:r.update(packet_sha256='0'*64))
    def test_source_corruption_even_after_wrapper_rehashed(self):
        s=copy.deepcopy(self.sources[0]);s['document']['peak_lmp_usd_mwh']['$numberDouble']='999.0';s['document_sha256']=sha(canonical(s['document']))
        with self.assertRaisesRegex(ValueError,'payload checksum'):verify_source(s)
if __name__=='__main__':unittest.main()
