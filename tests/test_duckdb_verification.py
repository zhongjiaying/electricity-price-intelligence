"""Boundary and failure-detection tests; synthetic inputs never enter production outputs."""
import sys
from pathlib import Path
import tempfile
import unittest
try:
    import duckdb
except ModuleNotFoundError:
    duckdb = None
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'jobs'))
if duckdb is not None:
    from verify_duckdb import compare_rows,equal_value,register_prices,literal
SQL=Path(__file__).resolve().parents[1]/'sql/duckdb'

@unittest.skipUnless(duckdb is not None, "Install requirements-duckdb.txt for DuckDB checks")
class VerificationTests(unittest.TestCase):
    def test_mismatch_missing_and_duplicate_are_detected(self):
        expected=[{'id':'a','n':2,'price':10.0},{'id':'b','n':3,'price':20.0}]
        self.assertFalse(compare_rows(expected[:1],expected,['id'])['passed'])
        self.assertFalse(compare_rows([dict(expected[0],n=3),expected[1]],expected,['id'])['passed'])
        self.assertFalse(compare_rows([dict(expected[0],price=10.1),expected[1]],expected,['id'])['passed'])
        with self.assertRaises(ValueError):compare_rows(expected+[expected[0]],expected,['id'])
        self.assertFalse(equal_value(float('nan'),float('nan'))[0])
        self.assertTrue(equal_value(10.0+1e-12,10.0)[0])

    def test_dst_calendar_and_five_minute_islands(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);prices=root/'silver/prices';prices.mkdir(parents=True)
            con=duckdb.connect();con.execute("SET TimeZone='UTC'")
            con.execute('''CREATE TABLE fixture AS
              SELECT 'TH_NP15_GEN-APND' AS node_id,'RTM' AS market_run_id,
                     TIMESTAMP '2025-03-09 09:55:00'+i*INTERVAL '5 minutes' AS interval_start_utc,
                     TIMESTAMP '2025-03-09 10:00:00'+i*INTERVAL '5 minutes' AS interval_end_utc,
                     [200.0,201.0,0.0,200.0,-1.0,199.999][i+1]::DOUBLE AS lmp_usd_mwh,
                     0.0::DOUBLE AS energy_usd_mwh,0.0::DOUBLE AS congestion_usd_mwh,
                     0.0::DOUBLE AS loss_usd_mwh,0.0::DOUBLE AS ghg_usd_mwh,
                     DATE '2025-03-09' AS operating_date_pacific
              FROM range(6) t(i)''')
            con.execute('COPY fixture TO '+literal(prices/'fixture.parquet')+' (FORMAT PARQUET)')
            register_prices(con,root)
            self.assertEqual(con.execute('SELECT hour_pacific FROM prices ORDER BY interval_start_utc LIMIT 2').fetchall(),[(1,),(3,)])
            monthly=con.execute((SQL/'01_monthly_risk.sql').read_text()).fetchone()
            self.assertEqual(monthly[-2:],(1,3)) # zero not negative; exactly 200 is a spike
            episodes=con.execute((SQL/'04_spike_episodes.sql').read_text()).fetchall()
            self.assertEqual([r[4] for r in episodes],[10,5]) # continuous across spring DST jump
            hourly=con.execute((SQL/'02_hourly_negative.sql').read_text()).fetchall()
            self.assertEqual({r[2] for r in hourly},{1}) # Sunday=1 as in Spark
            # Fall DST repeats 01:xx but UTC timestamps remain distinct.
            result=con.execute("SELECT hour(timezone('America/Los_Angeles', timezone('UTC', t))) FROM (VALUES (TIMESTAMP '2025-11-02 08:55:00'),(TIMESTAMP '2025-11-02 09:00:00')) v(t)").fetchall()
            self.assertEqual(result,[(1,),(1,)])
            for sql in SQL.glob('*.sql'):con.execute(sql.read_text()).fetchall()
            con.close()

    def test_pair_direction_and_interpolated_quantiles(self):
        con=duckdb.connect()
        con.execute('''CREATE TABLE prices AS SELECT *,
          DATE '2025-04-25' AS operating_date_pacific,'RTM' AS market_run_id,
          TIMESTAMP '2025-04-25 17:15:00' AS interval_start_utc,
          0.0 AS energy_usd_mwh,lmp_usd_mwh AS congestion_usd_mwh,0.0 AS loss_usd_mwh,0.0 AS ghg_usd_mwh
          FROM (VALUES ('TH_NP15_GEN-APND',1240.0),('TH_SP15_GEN-APND',-15.0)) t(node_id,lmp_usd_mwh)''')
        row=con.execute((SQL/'05_hub_spreads.sql').read_text()).fetchone()
        self.assertEqual(row[1],1);self.assertEqual(row[2],1255.0);self.assertEqual(row[3],1255.0)
        q=con.execute('SELECT quantile_cont(x::DOUBLE,[0.50,0.95]) FROM (VALUES (-1.0),(0.0),(10.0),(20.0)) t(x)').fetchone()[0]
        self.assertAlmostEqual(q[0],5.0);self.assertAlmostEqual(q[1],18.5);con.close()

if __name__=='__main__':unittest.main()
