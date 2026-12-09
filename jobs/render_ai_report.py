#!/usr/bin/env python3
"""Re-verify raw model output, exercise corruption checks, then render a demo page."""
import copy,html,json,sys
from pathlib import Path
from ai_explain import build_packet,validate,load,save,sha,canonical

def render(sources_path,run_dir):
    root=Path(run_dir);sources=load(sources_path);packet=build_packet(sources)
    assert packet==load(root/'evidence-packet.json')
    raw=load(root/'response.json');candidate=raw['candidates'][0]
    assert candidate['finishReason']=='STOP'
    output=json.loads(''.join(p.get('text','') for p in candidate['content']['parts'] if not p.get('thought')))
    assert output==load(root/'model-output.json')
    verified=validate(packet,output);saved=load(root/'validation.json')
    assert verified['explanations']==saved['explanations']
    assert saved['response_sha256']==sha(canonical(raw))
    assert saved['request_sha256']==sha(canonical(load(root/'request.json')))
    assert load(root/'RUN_SUCCESS.json')['validation_sha256']==sha((root/'validation.json').read_bytes())
    mutations={
      'wrong_number':lambda x:x['explanations'][0]['facts'][0].update(value='999.00'),
      'wrong_unit':lambda x:x['explanations'][0]['facts'][0].update(unit='percent'),
      'wrong_source_same_number':lambda x:x['explanations'][0]['facts'][0].update(source_id='event_zp26'),
      'wrong_source_hash':lambda x:x['explanations'][0]['facts'][0].update(source_sha256='0'*64),
      'wrong_scope':lambda x:x['explanations'][0]['scope'].update(node_id='TH_SP15_GEN-APND'),
      'wrong_period':lambda x:x['explanations'][2]['scope'].update(period_id='2025'),
      'unsupported_classification':lambda x:x['explanations'][2].update(classification='NO_ELEVATED_NEGATIVE_PATTERN'),
      'unsupported_cause':lambda x:x['explanations'][0].update(explanation='A transmission failure caused this event.')}
    results=[]
    for name,change in mutations.items():
        broken=copy.deepcopy(output);change(broken)
        try:validate(packet,broken)
        except ValueError:results.append({'mutation':name,'rejected':True})
        else:raise AssertionError('Corruption escaped: '+name)
    evaluation={'status':'passed','evaluated_cases':verified['case_count'],'facts_verified':verified['facts_verified'],'classification_matches':verified['case_count'],
                'actual_response_mutations':results,'response_id':raw.get('responseId'),'model_version':raw.get('modelVersion'),
                'verified_utc':saved['verified_utc'],'scope':'Five fixed historical cases only; not a general hallucination-rate estimate. Numbers use validated rendering, not unrestricted model prose.',
                'sources_sha256':sha(Path(sources_path).read_bytes()),'response_sha256':sha(canonical(raw))}
    save(root/'evaluation.json',evaluation)
    e=lambda v:html.escape(str(v),quote=True)
    cards=[]
    for case in verified['explanations']:
        rows=''.join(f'<tr><td>{e(f["label"])}</td><td class="value">{e(f["value"])} <small>{e(f["unit"])}</small></td><td><a href="#src-{e(f["source_id"])}">{e(f["source_id"])}</a></td></tr>' for f in case['facts'])
        context=' · '.join(f'{k}: {v}' for k,v in case['scope'].items())
        cards.append(f'<article><div class="case-id">{e(case["case_id"])} <span>VALIDATED</span></div><h2>{e(case["title"])}</h2><p class="scope">{e(context)}</p><div class="table-wrap"><table><thead><tr><th>Verified fact</th><th>Value</th><th>Source</th></tr></thead><tbody>{rows}</tbody></table></div><p class="explanation">{e(case["explanation"])}</p><p class="note">{e(case["limitation"])}</p></article>')
    source_rows=''.join(f'<tr id="src-{e(s["id"])}"><td>{e(s["id"])}</td><td>{e(s["provenance"])}</td><td><code>{e(s["document_sha256"])}</code></td></tr>' for s in sources)
    page='''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Verified AI event explanations</title><style>
:root{--ink:#14243f;--teal:#087f83;--muted:#65758b}*{box-sizing:border-box}body{margin:0;font:16px/1.6 Arial,sans-serif;background:#f4f7fb;color:var(--ink)}header{background:#101f37;color:white;padding:38px max(24px,calc((100vw - 1280px)/2));}header a{color:#71d3d0;font-size:14px;text-decoration:none}h1{font-size:38px;line-height:1.2;margin:18px 0 12px;letter-spacing:-1px}header p{color:#bdcce0;max-width:1000px}main{max-width:1328px;margin:auto;padding:28px 24px}.metrics{display:flex;gap:45px;margin-bottom:25px;flex-wrap:wrap}.metrics strong{font-size:32px;color:var(--teal);display:block}.metrics small{color:var(--muted)}article{background:white;padding:28px 32px;border:1px solid #e2e9f2;border-radius:12px;margin:0 0 22px}h2{font-size:23px;margin:8px 0 12px;line-height:1.3}.case-id{font-size:12px;color:var(--muted);letter-spacing:.04em}.case-id span{float:right;color:var(--teal)}.scope{font-size:13px;color:var(--muted);overflow-wrap:anywhere}.table-wrap{overflow:auto}table{border-collapse:collapse;width:100%;text-align:left;font-size:14px}td,th{padding:11px 13px;border-bottom:1px solid #e9eef5}th{color:var(--muted);font-size:12px;background:#f8fafc}.value{font-weight:700;white-space:nowrap}.value small{font-weight:400;color:var(--muted)}a{color:#3064bd}.explanation{font-size:16px;max-width:1050px}.note{font-size:12px;color:var(--muted);border-top:1px solid #e9eef5;padding-top:13px}code{font-size:11px;overflow-wrap:anywhere}footer{font-size:12px;color:var(--muted);margin:20px 0}@media(max-width:600px){h1{font-size:28px}article{padding:20px 17px}main{padding:20px 12px}.metrics{gap:20px}.metrics strong{font-size:26px}h2{font-size:20px}}
</style></head><body><header><a href="../">← Price Intelligence dashboard</a><h1>Verified AI event explanations</h1><p>A bounded model step classifies historical cases and cites verified facts. A deterministic validator checks every value, unit, period and source before the explanation is published.</p></header><main>'''
    page+=f'<section class="metrics"><div><strong>{verified["case_count"]} / {verified["case_count"]}</strong><small>Historical cases validated</small></div><div><strong>{verified["facts_verified"]} / {verified["facts_verified"]}</strong><small>Facts matched to sources</small></div><div><strong>{len(results)} / {len(results)}</strong><small>Corrupted outputs rejected</small></div></section><p class="scope">Model: {e(raw.get("modelVersion"))} · Verified: {e(saved["verified_utc"])} · Fixed historical evidence snapshot; not a live AI feed</p>'
    page+=''.join(cards)+f'<article><h2>Source register</h2><p class="scope">Retained Atlas serving documents were already reconciled to Spark and DuckDB. Document hashes and exact field pointers remain in the evidence packet. Source aliases above link to this register.</p><div class="table-wrap"><table><thead><tr><th>Source ID</th><th>Provenance</th><th>Document SHA-256</th></tr></thead><tbody>{source_rows}</tbody></table></div></article><footer>{e(evaluation["scope"])}</footer></main></body></html>'
    (root/'ai-explanations.html').write_text(page)
    print(json.dumps(evaluation))
if __name__=='__main__':render(sys.argv[1],sys.argv[2])
