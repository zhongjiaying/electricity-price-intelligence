"""Offline regression checks; real Atlas writes require a separate import report."""
from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'jobs'))
HAS_DEPS = all(importlib.util.find_spec(n) is not None for n in ('duckdb', 'pymongo'))
if HAS_DEPS:
    import atlas_serving as a


@unittest.skipUnless(HAS_DEPS, 'Install requirements-atlas.txt')
class AtlasServingTests(unittest.TestCase):
    def test_weighted_annual_counts_and_exact_quantiles(self):
        monthly = [{'node_id': 'n', 'month': f'2025-{m:02}', 'intervals': m,
                    'negative_intervals': 1, 'spike_intervals': 0, 'mean_lmp': m,
                    'price_quantiles': [1, 2, 3]} for m in range(1, 13)]
        q = dict(observations=78, **{k: 99.0 for k in ('p01', 'p05', 'p25', 'p50', 'p75', 'p95', 'p99')})
        docs = a.build_risks(monthly, {'n': q}, {})
        annual = docs[-1]
        self.assertEqual(annual['intervals'], 78)
        self.assertAlmostEqual(annual['negative_rate'], 12 / 78)
        self.assertAlmostEqual(annual['mean_lmp_usd_mwh'], 650 / 78)
        self.assertEqual(annual['quantiles_usd_mwh']['p50'], 99)
        with self.assertRaises(ValueError):
            a.build_risks(monthly[:-1], {'n': q}, {})

    def test_dst_period_bounds(self):
        start, end = a.period_bounds('2025-03')
        self.assertEqual((end - start).total_seconds() / 3600, 743)
        self.assertEqual(a.period_bounds('2025')[0].hour, 8)

    def test_hash_millisecond_round_trip_and_tamper(self):
        d = a.seal({'_id': 'x', 'when': datetime(2025, 1, 1, microsecond=123456)})
        decoded = a.json_util.loads(a.encode(d), json_options=a.json_util.JSONOptions(tz_aware=True))
        self.assertEqual(decoded, d)
        self.assertEqual(decoded['when'].microsecond, 123000)
        decoded['_id'] = 'changed'
        self.assertNotEqual(a.seal(decoded)['payload_sha256'], d['payload_sha256'])
        with self.assertRaises(ValueError):
            a.seal({'bad': float('nan')})

    def test_price_rank_prioritizes_event_time(self):
        t = datetime(2025, 1, 1, tzinfo=timezone.utc)
        newer = {'interval_start_utc': t, 'observed_at_utc': t, 'event_id': 'a'}
        old_late = dict(newer, interval_start_utc=t-timedelta(minutes=5), observed_at_utc=t+timedelta(hours=1))
        correction = dict(newer, observed_at_utc=t+timedelta(minutes=1))
        self.assertGreater(a.rank(newer), a.rank(old_late))
        self.assertGreater(a.rank(correction), a.rank(newer))
        pipeline = a.latest_update(newer)
        condition, replacement, otherwise = pipeline[0]['$replaceWith']['$cond']
        self.assertEqual(len(condition['$or']), 4)
        self.assertEqual(replacement, {'$literal': newer})
        self.assertEqual(otherwise, '$$ROOT')

    def test_committed_only_and_row_count_validation(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            committed = root/'batches/batch-00000000'
            (committed/'silver').mkdir(parents=True)
            con = a.duckdb.connect()
            con.execute('CREATE TABLE prices(event_id VARCHAR,node_id VARCHAR,market_run_id VARCHAR, '
                        'interval_start_utc TIMESTAMP,interval_end_utc TIMESTAMP,observed_at_utc TIMESTAMP, '
                        'lmp_usd_mwh DOUBLE,energy_usd_mwh DOUBLE,congestion_usd_mwh DOUBLE, '
                        'loss_usd_mwh DOUBLE,ghg_usd_mwh DOUBLE,is_negative BOOLEAN,is_spike_ge_200 BOOLEAN)')
            t = datetime(2025, 1, 1)
            for n in sorted(a.NODES):
                con.execute('INSERT INTO prices VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                            [n, n, 'RTM', t, t+timedelta(minutes=5), t, 10., 8., 1., 1., 0., False, False])
            dest = str(committed/'silver/part.parquet').replace("'", "''")
            con.execute(f"COPY prices TO '{dest}' (FORMAT PARQUET)")
            con.close()
            marker = {'status': 'committed', 'batch_id': 0, 'table_rows': {'silver': 6},
                      'completed_utc': '2025-01-01T01:00:00Z'}
            (committed/'_COMMITTED.json').write_text(json.dumps(marker))
            partial = root/'batches/batch-00000001/silver'
            partial.mkdir(parents=True)
            (partial/'part.parquet').write_bytes(b'incomplete upload must not be read')
            docs, batches, inputs = a.load_latest(root, 'gs://example/live')
            self.assertEqual(len(docs), 6)
            self.assertEqual(len(batches), 1)
            self.assertEqual(len(inputs), 2)
            marker['table_rows']['silver'] = 7
            (committed/'_COMMITTED.json').write_text(json.dumps(marker))
            with self.assertRaises(ValueError):
                a.load_latest(root, 'gs://example/live')

    def test_readback_rejects_changed_content(self):
        expected = a.seal({'_id': '1', 'price': 10.})
        class Collection:
            def find(self, query):
                return [dict(expected, price=99.)]
        with self.assertRaises(ValueError):
            a.verify_documents(Collection(), [expected])


if __name__ == '__main__':
    unittest.main()
