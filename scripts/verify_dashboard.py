#!/usr/bin/env python3
"""Compare public dashboard fields directly with Atlas; never output credentials."""
import json,sys,urllib.request,urllib.error
from datetime import datetime,timezone
from pathlib import Path
from dashboard.data import AtlasReader,PRICE_FIELDS,RISK_FIELDS,EVENT_FIELDS,checked
config=json.loads(Path('/opt/epi/config/live_atlas.json').read_text())
with urllib.request.urlopen('http://127.0.0.1:8080/api/snapshot',timeout=40) as response:api=json.load(response)
reader=AtlasReader(config);direct=reader.read();db=reader.mongo[config['database']]
# Read exact source documents for every exposed row, not rounded display values.
comparisons={}
for key,collection,fields in [('latest_prices','latest_prices',PRICE_FIELDS),('risk_summaries','risk_summaries',RISK_FIELDS),('historical_events','spike_events',EVENT_FIELDS),('live_events','spike_events',EVENT_FIELDS)]:
    for row in api[key]:
        query={'node_id':row['node_id']}
        if key=='latest_prices':query['market_run_id']='RTM'
        elif key=='risk_summaries':query.update(dataset_id='history-2025-01',period_id=row['period_id'],period_type=row['period_type'])
        else:query.update(dataset_id='history-2025-01' if key=='historical_events' else config['dataset_id'],event_type=row['event_type'],start_utc=datetime.fromisoformat(row['start_utc'].replace('Z','+00:00')))
        doc=db[collection].find_one(query)
        assert doc and checked(doc,fields)==row, f'Atlas/API comparison changed or failed: {key}'
    comparisons[key]=len(api[key])
for name in ['historical_events_total','live_events_total','active_live_events_total','historical_risk_documents']:
    assert api['summary'][name]==direct['summary'][name],name
assert 'mongodb' not in json.dumps(api).lower()
assert 'gs://' not in json.dumps(api)
try:urllib.request.urlopen(urllib.request.Request('http://127.0.0.1:8080/api/snapshot',method='POST'),timeout=10)
except urllib.error.HTTPError as e:assert e.code==405
else:raise AssertionError('Write request accepted')
report={'status':'passed','verified_utc':datetime.now(timezone.utc).isoformat(),'comparisons':comparisons,'summary':api['summary'],'read_only_http':True,'secrets_excluded':True,'latest_prices':api['latest_prices'],'scheduled_stop_utc':api['scheduled_stop_utc']}
Path(sys.argv[1]).write_text(json.dumps(report,indent=2)+'\n')
print(json.dumps({k:v for k,v in report.items() if k!='latest_prices'}))
