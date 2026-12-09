"""Small adversarial fixtures: UTC hour boundary, duplicates, invalid market.

Run: JAVA_HOME=... python -m unittest discover -s tests -v
These are synthetic test fixtures, not project findings.
"""
import copy
import csv
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('batch_pipeline', ROOT/'jobs/batch_pipeline.py')
pipeline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pipeline)


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = pipeline.build_session('local[2]',2)
        cls.spark.sparkContext.setLogLevel('ERROR')
        cls.base = pipeline.load_config(ROOT/'config/april_2025.json')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def fixture(self, directory, issue=None):
        cfg = copy.deepcopy(self.base)
        cfg['analysis_start_utc'] = '2025-04-01T07:55:00+00:00'
        cfg['analysis_end_utc_exclusive'] = '2025-04-01T08:05:00+00:00'
        cfg['expected_intervals_per_node'] = 2
        cfg['nodes'] = cfg['nodes'][:1]
        raw = directory/'raw'
        csvdir = raw/'caiso/extracted/test'
        csvdir.mkdir(parents=True)
        rows = []
        for start,end in [('07:55','08:00'),('08:00','08:05')]:
            for comp,value in [('LMP','10'),('MCE','8'),('MCC','1'),('MCL','1'),('MGHG','0')]:
                rows.append({'INTERVALSTARTTIME_GMT':f'2025-04-01T{start}:00Z',
                             'INTERVALENDTIME_GMT':f'2025-04-01T{end}:00Z',
                             'NODE':cfg['nodes'][0]['node_id'],'MARKET_RUN_ID':'RTM','LMP_TYPE':comp,'VALUE':value})
        duplicate = dict(rows[0])
        if issue == 'conflict':
            duplicate['VALUE'] = '11'
        rows.append(duplicate)
        if issue == 'null_market':
            rows[0]['MARKET_RUN_ID'] = ''
        with (csvdir/'input.csv').open('w',newline='') as f:
            writer = csv.DictWriter(f,fieldnames=cfg['schemas']['caiso']);writer.writeheader();writer.writerows(rows)
        eiafile = raw/cfg['eia_relative_path'];eiafile.parent.mkdir(parents=True)
        with eiafile.open('w',newline='') as f:
            writer = csv.DictWriter(f,fieldnames=cfg['schemas']['eia']);writer.writeheader()
            for hour,value in [('8','100'),('9','200')]:
                row = {'Balancing Authority':'CISO','UTC Time at End of Hour':f'04/01/2025 {hour}:00:00 AM',
                       'Demand (MW)':value,'Net Generation (MW)':value,
                       'Net Generation (MW) from Solar without Integrated Battery Storage':'10',
                       'Net Generation (MW) from Wind without Integrated Battery Storage':'5'}
                writer.writerow(row)
        return cfg,raw

    def test_hour_end_mapping_duplicate_and_missing_battery(self):
        with tempfile.TemporaryDirectory(prefix='epi-test-') as td:
            root = Path(td); cfg,raw = self.fixture(root)
            output = root/'output'
            report = pipeline.run(self.spark,cfg,str(raw),str(output))
            self.assertEqual(report['metrics']['overlap_removed'],1)
            self.assertEqual(report['metrics']['panel_rows'],2)
            self.assertEqual(report['metrics']['battery_nulls'],2)
            rows = self.spark.read.parquet(str(output/'gold/mart_lmp_context')).orderBy('interval_start_utc').collect()
            self.assertEqual([r.demand_mw for r in rows],[100.,200.])
            # Python-collected naive timestamps use the host timezone. Verify
            # UTC hour semantics inside Spark's UTC session instead.
            utc_hours = self.spark.read.parquet(str(output/'gold/mart_lmp_context')).orderBy('interval_start_utc').selectExpr('hour(hour_end_utc) as utc_hour').collect()
            self.assertEqual([r.utc_hour for r in utc_hours],[8,9])
            self.assertTrue((output/'RUN_SUCCESS.json').exists())
            with self.assertRaisesRegex(ValueError,'already exists'):
                pipeline.run(self.spark,cfg,str(raw),str(output))

    def test_conflicting_duplicate_fails_and_records_failure(self):
        with tempfile.TemporaryDirectory(prefix='epi-test-') as td:
            root = Path(td); cfg,raw = self.fixture(root,'conflict')
            with self.assertRaisesRegex(ValueError,'overlap_values_agree'):
                pipeline.run(self.spark,cfg,str(raw),str(root/'output'))
            report = json.loads((root/'output/reports/validation.json').read_text())
            self.assertEqual(report['status'],'failed')
            self.assertFalse((root/'output/RUN_SUCCESS.json').exists())

    def test_null_market_is_quarantined(self):
        with tempfile.TemporaryDirectory(prefix='epi-test-') as td:
            root = Path(td); cfg,raw = self.fixture(root,'null_market')
            with self.assertRaisesRegex(ValueError,'invalid_rows'):
                pipeline.run(self.spark,cfg,str(raw),str(root/'output'))
            self.assertEqual(self.spark.read.parquet(str(root/'output/quarantine/lmp')).count(),1)

    def test_config_rejects_naive_time(self):
        with tempfile.TemporaryDirectory(prefix='epi-test-') as td:
            cfg = copy.deepcopy(self.base); cfg['analysis_start_utc'] = '2025-04-01T07:00:00'
            path = Path(td)/'config.json';path.write_text(json.dumps(cfg))
            with self.assertRaisesRegex(ValueError,'timezone-aware'):
                pipeline.load_config(path)


if __name__ == '__main__':
    unittest.main()
