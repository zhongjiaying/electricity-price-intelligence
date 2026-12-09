#!/usr/bin/env python3
"""Download immutable official-source inputs. Python 3.9+ standard library only."""
import argparse, csv, hashlib, io, json, subprocess, time, zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

ROOT = Path(__file__).resolve().parents[1]
NODES = ['TH_NP15_GEN-APND','TH_SP15_GEN-APND','TH_ZP26_GEN-APND',
         'DLAP_PGAE-APND','DLAP_SCE-APND','DLAP_SDGE-APND']
CAISO = 'https://oasis.caiso.com/oasisapi/SingleZip'
EIA = 'https://www.eia.gov/electricity/gridmonitor/sixMonthFiles/EIA930_BALANCE_2025_Jan_Jun.csv'

def stamp(): return datetime.now(timezone.utc).isoformat()
def sha(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for b in iter(lambda:f.read(1024*1024),b''): h.update(b)
    return h.hexdigest()
def validate(path,kind):
    if kind=='caiso':
        with zipfile.ZipFile(path) as z:
            bad=z.testzip()
            if bad: raise ValueError('ZIP CRC failed: '+bad)
            members=z.namelist()
            if not members or any(not n.lower().endswith('.csv') for n in members):
                raise ValueError('OASIS did not return data CSV: '+str([(n,z.read(n)[:1000].decode(errors='replace')) for n in members]))
            for n in members:
                with z.open(n) as f:
                    r=csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig'))
                    if not {'NODE','VALUE','LMP_TYPE','INTERVALSTARTTIME_GMT'}<=set(r.fieldnames or []):
                        raise ValueError('Unexpected CAISO schema')
                    if next(r,None) is None: raise ValueError('Empty CAISO CSV')
    else:
        with path.open(encoding='utf-8-sig') as f:
            r=csv.DictReader(f)
            if not {'Balancing Authority','UTC Time at End of Hour','Demand (MW)'}<=set(r.fieldnames or []):
                raise ValueError('Unexpected EIA schema (possibly HTML error response)')
            if next(r,None) is None: raise ValueError('Empty EIA CSV')

def acquire(path,url,kind,refresh=False):
    path.parent.mkdir(parents=True,exist_ok=True)
    log=ROOT/'logs'/'downloads.jsonl'; log.parent.mkdir(exist_ok=True)
    started=stamp(); status='validated_existing_file'; http=None
    if not path.exists() or refresh:
        part=path.with_suffix(path.suffix+'.part')
        for attempt in range(1,4):
            t=time.monotonic()
            proc=subprocess.run(['curl','--fail','--location','--silent','--show-error',
                '--connect-timeout','30','--max-time','240','--output',str(part),
                '--write-out','%{http_code}',url],capture_output=True,text=True)
            event={'started_utc':started,'url':url,'attempt':attempt,'curl_returncode':proc.returncode,
                   'http_status':proc.stdout,'elapsed_seconds':round(time.monotonic()-t,3),
                   'error':proc.stderr.strip()}
            try:
                if proc.returncode: raise RuntimeError(proc.stderr)
                validate(part,kind)
                part.replace(path); status='downloaded'; http=proc.stdout
                event['validation']='passed'
                with log.open('a') as f: f.write(json.dumps(event)+'\n')
                break
            except Exception as e:
                event['validation_error']=str(e)
                with log.open('a') as f: f.write(json.dumps(event)+'\n')
                if part.exists(): part.replace(path.with_suffix(path.suffix+f'.failed{attempt}'))
                if attempt==3: raise
                time.sleep(10*attempt)
    validate(path,kind)
    rec={'path':str(path.relative_to(ROOT)),'source_url':url,'bytes':path.stat().st_size,
         'sha256':sha(path),'checked_utc':stamp(),'file_mtime_utc':datetime.fromtimestamp(path.stat().st_mtime,timezone.utc).isoformat(),
         'status':status,'http_status_this_run':http}
    print(json.dumps(rec),flush=True)
    return rec

def caiso_url(start,end,nodes=None):
    params={'queryname':'PRC_INTVL_LMP','startdatetime':start.strftime('%Y%m%dT%H:%M-0000'),
            'enddatetime':end.strftime('%Y%m%dT%H:%M-0000'),'version':'2','resultformat':'6','market_run_id':'RTM'}
    params.update({'node':','.join(nodes)} if nodes else {'grp_type':'ALL'})
    return CAISO+'?'+urlencode(params)

def main():
    parser=argparse.ArgumentParser(); parser.add_argument('--refresh',action='store_true'); args=parser.parse_args()
    recs=[]
    start=datetime(2025,4,1,7,tzinfo=timezone.utc)
    recs.append(acquire(ROOT/'data/raw/eia/EIA930_BALANCE_2025_Jan_Jun.csv',EIA,'eia',args.refresh))
    recs.append(acquire(ROOT/'data/raw/caiso/discovery_20250401T0700Z.zip',caiso_url(start,start+timedelta(hours=1)),'caiso',args.refresh))
    stop=datetime(2025,5,1,7,tzinfo=timezone.utc)
    current=start
    while current<stop:
        end=min(current+timedelta(days=7),stop)
        name=f'california_6_aggregate_{current:%Y%m%d}_{end:%Y%m%d}.zip'
        recs.append(acquire(ROOT/'data/raw/caiso'/name,caiso_url(current,end,NODES),'caiso',args.refresh))
        current=end
        (ROOT/'reports').mkdir(exist_ok=True)
        (ROOT/'reports/download_manifest.json').write_text(json.dumps({'generated_utc':stamp(),'files':recs},indent=2)+'\n')
        if current<stop: time.sleep(5)
    config={'market':'RTM','report':'PRC_INTVL_LMP','resolution_minutes':5,
        'analysis_start_utc':start.isoformat(),'analysis_end_utc_exclusive':stop.isoformat(),
        'analysis_timezone':'America/Los_Angeles','aggregate_nodes':NODES,
        'scope_note':'Six California aggregate pricing locations, not individual physical nodes or a statewide nodal census. ALL discovery includes broader market geography and must not be labeled California-only.',
        'eia_balancing_authority':'CISO','eia_period':'2025 Jan-Jun',
        'hour_alignment':'EIA timestamps label hour END. Match CAISO interval start to floor_UTC_hour(start)+1 hour; never join directly to EIA hour-end without this adjustment.'}
    (ROOT/'config/acquisition_scope.json').write_text(json.dumps(config,indent=2)+'\n')
    print('ACQUISITION_COMPLETE',flush=True)

if __name__=='__main__': main()
