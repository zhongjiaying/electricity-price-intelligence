"""Independently recompute full-year Silver prices and compare with saved Spark outputs.

DuckDB runs on one machine. This validates analytical computations on the shared
Silver snapshot, not independent raw-source acquisition or the entire Spark ETL.
"""
import argparse
import csv
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo
import hashlib
import json
import math
from pathlib import Path
import platform
import time
import zipfile
import duckdb

NODES = ['TH_NP15_GEN-APND','TH_SP15_GEN-APND','TH_ZP26_GEN-APND',
         'DLAP_PGAE-APND','DLAP_SCE-APND','DLAP_SDGE-APND']
ATOL, RTOL = 1e-8, 1e-10
KEYS = {
 '01_monthly_risk':['node_id','month'],
 '02_hourly_negative':['node_id','hour_pacific','day_of_week'],
 '03_spatial_divergence':['interval_start_utc'],
 '04_spike_episodes':['node_id','start_utc'],
 '05_hub_spreads':['operating_date_pacific'],
 '06_price_quantiles':['node_id'],
 '07_month_hour_negative':['node_id','month','hour_pacific'],
}


def literal(s):
    return "'"+str(s).replace("'","''")+"'"


def serial(v):
    if isinstance(v, datetime):
        if v.tzinfo: v=v.astimezone(timezone.utc).replace(tzinfo=None)
        return v.isoformat(timespec='microseconds')+'Z'
    if isinstance(v,date): return v.isoformat()
    if isinstance(v,(list,tuple)): return [serial(x) for x in v]
    return v


def fetch(con, sql):
    cur=con.execute(sql)
    cols=[d[0] for d in cur.description]
    return [dict(zip(cols,row)) for row in cur.fetchall()]


def equal_value(a,b):
    if a is None or b is None: return a is None and b is None,0.0
    if isinstance(a,(list,tuple)) or isinstance(b,(list,tuple)):
        if not isinstance(a,(list,tuple)) or not isinstance(b,(list,tuple)) or len(a)!=len(b):return False,0.0
        pairs=[equal_value(x,y) for x,y in zip(a,b)]
        return all(x[0] for x in pairs),max((x[1] for x in pairs),default=0.0)
    if isinstance(a,int) and isinstance(b,int):return a==b,0.0
    if isinstance(a,(int,float)) and isinstance(b,(int,float)):
        if not math.isfinite(a) or not math.isfinite(b):return False,0.0
        diff=abs(a-b)
        return diff<=ATOL+RTOL*max(abs(a),abs(b)),diff
    return serial(a)==serial(b),0.0


def compare_rows(actual, expected, keys):
    def index(rows):
        out={}
        for row in rows:
            key=tuple(serial(row[k]) for k in keys)
            if key in out: raise ValueError('Duplicate comparison key: '+str(key))
            out[key]=row
        return out
    a,b=index(actual),index(expected)
    missing,extra=set(b)-set(a),set(a)-set(b)
    differences=[];compared=0;bad_cells=0;max_diff=0.0
    for key in sorted(set(a)&set(b)):
        if set(a[key])!=set(b[key]):raise ValueError('Comparison column mismatch')
        for field in b[key]:
            if field in keys:continue
            compared+=1
            ok,diff=equal_value(a[key][field],b[key][field]);max_diff=max(max_diff,diff)
            if not ok:
                bad_cells+=1
                if len(differences)<20:
                    differences.append({'key':key,'column':field,'duckdb':serial(a[key][field]),'spark':serial(b[key][field])})
    return {'passed':not missing and not extra and bad_cells==0,'duckdb_rows':len(a),'spark_rows':len(b),
            'missing_keys':len(missing),'extra_keys':len(extra),'compared_values':compared,
            'mismatched_values':bad_cells,'max_absolute_numeric_difference':max_diff,
            'difference_examples':differences,'missing_examples':list(sorted(missing))[:5],
            'extra_examples':list(sorted(extra))[:5]}


def register_prices(con, history):
    path=Path(history)/'silver/prices/**/*.parquet'
    con.execute('CREATE TEMP VIEW source_prices AS SELECT * FROM read_parquet('+literal(path)+',hive_partitioning=true)')
    # Ignore Spark-derived flags and calendar columns for all recomputations.
    con.execute('''CREATE TEMP VIEW prices AS
       WITH canonical AS (
         SELECT node_id,market_run_id,CAST(interval_start_utc AS TIMESTAMP) AS interval_start_utc,
                CAST(interval_end_utc AS TIMESTAMP) AS interval_end_utc,
                lmp_usd_mwh,energy_usd_mwh,congestion_usd_mwh,loss_usd_mwh,ghg_usd_mwh,
                timezone('America/Los_Angeles',timezone('UTC',CAST(interval_start_utc AS TIMESTAMP))) AS local_start
         FROM source_prices)
       SELECT * EXCLUDE(local_start),CAST(local_start AS DATE) AS operating_date_pacific,
              hour(local_start) AS hour_pacific FROM canonical''')


def quality(con, year):
    start=datetime(year,1,1,tzinfo=ZoneInfo('America/Los_Angeles'))
    end=datetime(year+1,1,1,tzinfo=ZoneInfo('America/Los_Angeles'))
    per_node=int((end.timestamp()-start.timestamp())/300)
    node_counts=fetch(con,'SELECT node_id,count(*) AS n FROM prices GROUP BY node_id')
    count=con.execute('SELECT count(*) FROM prices').fetchone()[0]
    distinct=con.execute('SELECT count(*) FROM (SELECT DISTINCT node_id,market_run_id,interval_start_utc FROM prices)').fetchone()[0]
    invalid=con.execute('''SELECT count(*) FROM prices WHERE node_id IS NULL OR market_run_id IS NULL
       OR market_run_id<>'RTM' OR interval_start_utc IS NULL OR interval_end_utc IS NULL
       OR epoch(interval_start_utc)%300<>0 OR interval_end_utc-interval_start_utc<>INTERVAL '5 minutes'
       OR lmp_usd_mwh IS NULL OR NOT isfinite(lmp_usd_mwh)
       OR energy_usd_mwh IS NULL OR NOT isfinite(energy_usd_mwh)
       OR congestion_usd_mwh IS NULL OR NOT isfinite(congestion_usd_mwh)
       OR loss_usd_mwh IS NULL OR NOT isfinite(loss_usd_mwh)
       OR ghg_usd_mwh IS NULL OR NOT isfinite(ghg_usd_mwh)
       OR abs(lmp_usd_mwh-energy_usd_mwh-congestion_usd_mwh-loss_usd_mwh-ghg_usd_mwh)>0.0005''').fetchone()[0]
    outside=con.execute('SELECT count(*) FROM prices WHERE operating_date_pacific IS NULL OR year(operating_date_pacific)<>?', [year]).fetchone()[0]
    calendar=con.execute('''SELECT count(*) FROM source_prices WHERE CAST(operating_date_pacific AS DATE)
       IS DISTINCT FROM CAST(timezone('America/Los_Angeles',timezone('UTC',CAST(interval_start_utc AS TIMESTAMP))) AS DATE)''').fetchone()[0]
    result={'rows':count,'expected_rows':per_node*6,'duplicate_primary_keys':count-distinct,
            'invalid_rows':invalid,'out_of_year_rows':outside,'calendar_mismatches':calendar,
            'per_node_counts':{r['node_id']:r['n'] for r in node_counts}}
    result['passed']=(count==per_node*6 and count==distinct and invalid==outside==calendar==0
                      and result['per_node_counts']=={n:per_node for n in NODES})
    return result


def file_info(p,root):
    return {'path':p.relative_to(root).as_posix(),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--history-root',type=Path,required=True)
    p.add_argument('--eda-root',type=Path,required=True)
    p.add_argument('--output-dir',type=Path,required=True)
    p.add_argument('--year',type=int,default=2025)
    p.add_argument('--execution-environment',default='local')
    p.add_argument('--source-uri',required=True)
    a=p.parse_args();out=a.output_dir.resolve();out.mkdir(parents=True,exist_ok=False)
    root=Path(__file__).resolve().parents[1];sqlroot=root/'sql/duckdb'
    report={'status':'running','started_utc':datetime.now(timezone.utc).isoformat(),
            'duckdb_version':duckdb.__version__,'python_version':platform.python_version(),
            'execution_environment':a.execution_environment,'source_uri':a.source_uri,'year':a.year,
            'scope':'Six aggregate locations; independent analytics over shared Spark Silver snapshot.',
            'tolerance':{'absolute':ATOL,'relative':RTOL,'counts_keys_dates':'exact'},
            'checks':[],'timings_seconds':{},'source_hashes':{f.name:hashlib.sha256(f.read_bytes()).hexdigest() for f in sorted(sqlroot.glob('*.sql'))},
            'runner_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    con=duckdb.connect(str(out/'analysis.duckdb'))
    con.execute("SET TimeZone='UTC'");con.execute("SET threads=2");con.execute("SET memory_limit='1GB'")
    try:
        baseline=json.loads((a.history_root/'reports/validation.json').read_text())
        if baseline['status']!='passed' or not baseline['all_checks_passed']:raise ValueError('Spark history baseline did not pass')
        eda=json.loads((a.eda_root/'execution_report.json').read_text())
        if eda['status']!='passed' or eda['validation_scope']!='full-year':raise ValueError('EDA baseline is not full-year passed')
        report['spark_baseline']={'history_application_id':baseline['application_id'],
            'eda_application_id':eda['manifest']['application_id'],'spark_version':baseline['spark_version']}
        for name in ['07_quantile_table.csv','02_negative_hours.csv']:
            assert hashlib.sha256((a.eda_root/name).read_bytes()).hexdigest()==eda['files'][name]['sha256'],name
        inputs=[file_info(f,a.history_root) for f in sorted(a.history_root.rglob('*.parquet'))]
        (out/'input_manifest.json').write_text(json.dumps({'source_uri':a.source_uri,'files':inputs},indent=2)+'\n')
        report['input_files']=len(inputs);report['input_bytes']=sum(f['bytes'] for f in inputs)
        register_prices(con,a.history_root)
        report['quality']=quality(con,a.year)
        if not report['quality']['passed']:raise ValueError('Independent full-year quality gate failed')
        for name,keys in KEYS.items():
            query=(sqlroot/(name+'.sql')).read_text().strip().rstrip(';')
            t=time.perf_counter();con.execute('CREATE TABLE d_'+name+' AS '+query)
            report['timings_seconds'][name]=round(time.perf_counter()-t,6)
            if name[:2] in ['01','02','03','04','05']:
                source='SELECT * FROM read_parquet('+literal(a.history_root/'gold'/name/'*.parquet')+')'
            else:
                csvname='07_quantile_table.csv' if name.startswith('06') else '02_negative_hours.csv'
                source='SELECT * FROM read_csv_auto('+literal(a.eda_root/csvname)+',header=true)'
            con.execute('CREATE TABLE s_'+name+' AS '+source)
            expected=fetch(con,'SELECT * FROM s_'+name)
            actual=fetch(con,'SELECT * FROM d_'+name)
            selection={}
            if name=='03_spatial_divergence':
                if len(expected)!=100:raise ValueError('Spatial baseline must have 100 intervals')
                keyset={serial(r['interval_start_utc']) for r in expected}
                cutoff=min(r['max_minus_min'] for r in expected)
                above={serial(r['interval_start_utc']) for r in actual if r['max_minus_min']>cutoff}
                selection={'all_intervals_computed':len(actual),'top100_cutoff':cutoff,
                    'missing_strictly_above_cutoff':len(above-keyset),
                    'note':'All reference keys checked; ties at cutoff may be selected in any order.'}
                actual=[r for r in actual if serial(r['interval_start_utc']) in keyset]
            result=compare_rows(actual,expected,keys)
            if selection.get('missing_strictly_above_cutoff',0):result['passed']=False
            report['checks'].append({'name':name,**result,**selection})
            export='SELECT * FROM d_'+name+(' ORDER BY max_minus_min DESC,interval_start_utc LIMIT 100' if name.startswith('03') else '')
            con.execute('COPY ('+export+') TO '+literal(out/(name+'.csv'))+' (HEADER,FORMAT CSV)')
            (out/(name+'_explain.txt')).write_text('\n'.join(str(x) for x in con.execute('EXPLAIN '+query).fetchall()))
        # Presentation-ready pairs come from independently computed and reference tables.
        metrics=[]
        specs=[('SP15 April negative share (%)','01_monthly_risk',"100.0*negative_intervals/intervals","node_id='TH_SP15_GEN-APND' AND month='2025-04'"),
          ('NP15-SP15 April 25 max absolute spread (USD/MWh)','05_hub_spreads','max_absolute_spread',"operating_date_pacific=DATE '2025-04-25'"),
          ('NP15-SP15 April 25 mean spread (USD/MWh)','05_hub_spreads','mean_spread',"operating_date_pacific=DATE '2025-04-25'"),
          ('Largest six-location spread (USD/MWh)','03_spatial_divergence','max(max_minus_min)','TRUE'),
          ('High-price location episodes','04_spike_episodes','count(*)','TRUE'),
          ('NP15 median price (USD/MWh)','06_price_quantiles','p50',"node_id='TH_NP15_GEN-APND'"),
          ('NP15 P99 price (USD/MWh)','06_price_quantiles','p99',"node_id='TH_NP15_GEN-APND'"),
          ('SP15 April 15:00 negative share (%)','07_month_hour_negative','negative_pct',"node_id='TH_SP15_GEN-APND' AND month=4 AND hour_pacific=15")]
        for label,name,expr,where in specs:
            d=con.execute(f'SELECT {expr} FROM d_{name} WHERE {where}').fetchone()[0]
            s=con.execute(f'SELECT {expr} FROM s_{name} WHERE {where}').fetchone()[0]
            ok,diff=equal_value(d,s);metrics.append({'metric':label,'duckdb':d,'spark':s,'absolute_difference':diff,'passed':ok})
        report['key_metrics']=metrics
        report['all_checks_passed']=all(c['passed'] for c in report['checks']) and all(m['passed'] for m in metrics)
        report['status']='passed' if report['all_checks_passed'] else 'failed'
    except Exception as exc:
        report.update(status='failed',all_checks_passed=False,error=str(exc))
    finally:
        con.close()
        report['completed_utc']=datetime.now(timezone.utc).isoformat()
        (out/'verification.json').write_text(json.dumps(report,indent=2,default=serial)+'\n')
    lines=['# DuckDB vs Spark verification','',f"Status: **{report['status']}**",'',
           'Independent DuckDB SQL reads the full Silver snapshot. Spark Gold and EDA outputs are reference results.',
           'Counts, identifiers and dates must match exactly. Floating-point tolerance: 1e-8 + 1e-10 × max(|a|, |b|).','',
           '| Query | DuckDB rows compared | Spark rows | Differences | Passed |','|---|---:|---:|---:|---|']
    for c in report['checks']:lines.append(f"| {c['name']} | {c['duckdb_rows']} | {c['spark_rows']} | {c['mismatched_values']} | {c['passed']} |")
    lines+=['','| Key metric | DuckDB | Spark | Passed |','|---|---:|---:|---|']
    for m in report.get('key_metrics',[]):lines.append(f"| {m['metric']} | {m['duckdb']:.10g} | {m['spark']:.10g} | {m['passed']} |")
    lines+=['','This is a single-machine analytical cross-check, not a distributed DuckDB deployment.',
            'Shared-Silver agreement does not independently validate raw acquisition or physical causes.']
    (out/'verification.md').write_text('\n'.join(lines)+'\n')
    files=[file_info(f,out) for f in sorted(out.iterdir()) if f.is_file()]
    (out/'file_manifest.json').write_text(json.dumps({'files':files},indent=2)+'\n')
    with zipfile.ZipFile(out/'duckdb-results.zip','x',zipfile.ZIP_DEFLATED) as z:
        for f in sorted(out.iterdir()):
            if f.is_file() and f.name!='duckdb-results.zip':z.write(f,f.name)
    print(json.dumps({'status':report['status'],'groups':len(report['checks']),
          'error':report.get('error'),'output':str(out),
          'bundle_sha256':hashlib.sha256((out/'duckdb-results.zip').read_bytes()).hexdigest()},indent=2))
    if report['status']!='passed':raise SystemExit(1)


if __name__=='__main__':main()
