'use strict';
const $=id=>document.getElementById(id);
const state={data:null,view:'overview',events:'live',page:0,networkFailed:false,busy:false};
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const num=(v,n=2)=>v==null?'—':Number(v).toLocaleString('en-US',{minimumFractionDigits:n,maximumFractionDigits:n});
const money=v=>v==null?'—':(v<0?'−$':'$')+num(Math.abs(v));
const pct=v=>v==null?'—':num(v*100,2)+'%';
const tz=()=>$('timezone').value;
const stamp=(v,short=false)=>v?new Intl.DateTimeFormat('en-US',{timeZone:tz(),...(short?{hour:'2-digit',minute:'2-digit',timeZoneName:'short'}:{month:'short',day:'2-digit',hour:'2-digit',minute:'2-digit',timeZoneName:'short'})}).format(new Date(v)):'—';
const loc=id=>state.data?.locations.find(l=>l.id===id)||{label:id,name:'',kind:''};
const selectRows=rows=>rows.filter(r=>$('location').value==='all'||r.node_id===$('location').value);
const tone=v=>v>=200?'spike':v<0?'negative':'normal';
const metric=(title,value,note='',compact=false)=>`<article class="metric"><div class="metric-label">${esc(title)}</div><strong class="${compact?'compact':''}">${esc(value)}</strong><small>${esc(note)}</small></article>`;
function bars(target,rows,key,format){
  if(!rows.length){$(target).innerHTML='<p class="muted">No observations in this selection.</p>';return;}
  const values=rows.map(r=>r[key]),lo=Math.min(0,...values),hi=Math.max(0,...values),range=hi-lo||1;
  const left=78,width=405,right=78,h=rows.length*39+36,x=v=>left+(v-lo)/range*width;
  let content=`<svg viewBox="0 0 ${left+width+right} ${h}" role="img" aria-label="${esc(rows.map(r=>loc(r.node_id).label+': '+format(r[key])).join('; '))}">`;
  for(let i=0;i<=4;i++){const val=lo+range*i/4,xx=x(val);content+=`<line x1="${xx}" x2="${xx}" y1="3" y2="${h-28}" stroke="#e9eef5"/><text x="${xx}" y="${h-7}" text-anchor="middle" fill="#8a98aa" style="font-size:11px">${esc(format(val))}</text>`;}
  rows.forEach((r,i)=>{const v=r[key],y=9+i*39,c=key==='lmp_usd_mwh'?({normal:'#5480d0',negative:'#d19a4b',spike:'#c96a71'}[tone(v)]):'#5480d0';content+=`<text x="0" y="${y+17}" fill="#536780">${esc(loc(r.node_id).label)}</text><rect x="${Math.min(x(0),x(v))}" y="${y}" width="${Math.max(1,Math.abs(x(v)-x(0)))}" height="24" rx="4" fill="${c}"/><text x="${left+width+12}" y="${y+17}" fill="#243b5a" style="font-size:12px">${esc(format(v))}</text>`;});
  $(target).innerHTML=content+'</svg>';
}
function freshness(){
  const d=state.data;if(!d)return;
  const s=d.summary,age=(Date.now()-Date.parse(s.oldest_interval_start_utc))/1000;
  const failed=state.networkFailed||d.refresh_failed,partial=s.locations_available!==6;
  const fresh=!failed&&!partial&&Number.isFinite(age)&&age>=-300&&age<=900;
  $('connection').className='connection '+(fresh?'fresh':'delayed');
  $('connection').textContent=failed?'Showing last successful snapshot':partial?'Partial location coverage':fresh?'Live data connected':'Source data delayed';
  const messages=[];
  if(failed)messages.push('Refresh failed. The last successful snapshot is retained; check the source timestamps below.');
  if(partial)messages.push(`Only ${s.locations_available} of 6 locations are available.`);
  if(!partial&&Number.isFinite(age)&&age>900)messages.push(`The oldest latest-price interval is ${Math.floor(age/60)} minutes old. A successful page refresh does not mean CAISO has published a newer interval.`);
  if(!s.aligned_interval)messages.push('Location timestamps differ or coverage is incomplete. The cross-location spread is withheld.');
  $('notice').hidden=!messages.length;$('notice').textContent=messages.join(' ');
}
function overview(){
  const d=state.data,rows=selectRows(d.latest_prices).sort((a,b)=>d.locations.findIndex(l=>l.id===a.node_id)-d.locations.findIndex(l=>l.id===b.node_id));
  const peak=rows.length?rows.reduce((a,b)=>a.lmp_usd_mwh>b.lmp_usd_mwh?a:b):null;
  $('overview-metrics').innerHTML=metric('Latest interval',stamp(d.summary.latest_interval_start_utc,true),'Interval start · '+stamp(d.summary.latest_interval_start_utc),true)+metric('Highest price',money(peak?.lmp_usd_mwh),peak?loc(peak.node_id).name:'No price available')+metric('Location spread',money(d.summary.spread_usd_mwh),'All six locations · same interval')+metric('High-price locations',`${rows.filter(r=>r.lmp_usd_mwh>=200).length} / ${rows.length}`,'Selected locations · LMP ≥ $200');
  $('price-cards').innerHTML=rows.length?rows.map(r=>`<article class="price-card ${tone(r.lmp_usd_mwh)}"><div class="card-top"><h3>${esc(loc(r.node_id).label)}</h3><span class="kind">${esc(loc(r.node_id).kind)}</span></div><div class="price">${money(r.lmp_usd_mwh)}</div><div class="card-status">${r.lmp_usd_mwh>=200?'High price':r.lmp_usd_mwh<0?'Negative price':'Below alert threshold'}</div><div class="card-time">${esc(stamp(r.interval_start_utc))}</div></article>`).join(''):'<p>No latest price is available.</p>';
  bars('price-chart',rows,'lmp_usd_mwh',v=>'$'+num(v,1));
  const active=selectRows(d.live_events).filter(e=>e.status==='active');
  $('live-watch').innerHTML=active.length?`<div class="watch-number">${active.length}</div><h3>High-price intervals recorded</h3><p>Selected locations in the loaded live window. These records are five-minute observations, not historical episodes.</p>`:`<div class="watch-icon" aria-hidden="true">✓</div><h3>No high-price intervals recorded</h3><p>No active LMP ≥ $200/MWh alerts for this selection in the loaded live window. Current prices and recorded alerts are separate measures.</p>`;
  $('component-rows').innerHTML=rows.map(r=>`<tr><td class="location-cell">${esc(loc(r.node_id).label)}<small>${esc(loc(r.node_id).name)}</small></td>${['energy_usd_mwh','congestion_usd_mwh','loss_usd_mwh','ghg_usd_mwh','lmp_usd_mwh'].map(k=>`<td class="value-${tone(r[k])}">${money(r[k])}</td>`).join('')}</tr>`).join('');
}
function riskRows(){return selectRows(state.data.risk_summaries).filter(r=>r.period_id===$('risk-period').value);}
function risk(){
  const rows=riskRows(),total=rows.reduce((n,r)=>n+r.intervals,0),neg=rows.reduce((n,r)=>n+r.negative_intervals,0),spike=rows.reduce((n,r)=>n+r.spike_intervals,0);
  $('risk-metrics').innerHTML=metric('Intervals analyzed',num(total,0),'Sum of location × five-minute intervals')+metric('Negative-price frequency',total?pct(neg/total):'—','Weighted by interval count · LMP < $0')+metric('High-price frequency',total?pct(spike/total):'—','Weighted by interval count · LMP ≥ $200');
  const key=$('risk-metric').value,isPrice=key==='mean_lmp_usd_mwh';
  $('risk-chart-title').textContent=$('risk-metric').selectedOptions[0].text;
  $('risk-chart-description').textContent=isPrice?'Average price across every interval in the selected period.':key==='negative_rate'?'Share of five-minute intervals with LMP below $0/MWh.':'Share of five-minute intervals with LMP at least $200/MWh.';
  bars('risk-chart',rows,key,isPrice?money:pct);
  $('risk-rows').innerHTML=rows.map(r=>`<tr><td class="location-cell">${esc(loc(r.node_id).label)}</td><td>${num(r.intervals,0)}</td><td>${money(r.mean_lmp_usd_mwh)}</td><td>${money(r.quantiles_usd_mwh.p50)}</td><td>${money(r.quantiles_usd_mwh.p95)}</td><td>${pct(r.negative_rate)}</td><td>${pct(r.spike_rate)}</td></tr>`).join('');
  const monthly=selectRows(state.data.risk_summaries).filter(r=>r.period_type==='month'),max=Math.max(.01,...monthly.map(r=>r.negative_rate));
  $('heat-max').textContent=pct(max);
  const months=Array.from({length:12},(_,i)=>`2025-${String(i+1).padStart(2,'0')}`);
  $('heatmap').innerHTML='<table class="heatmap"><thead><tr><th>Location</th>'+months.map(m=>`<th>${new Date(m+'-15T12:00:00Z').toLocaleString('en-US',{month:'short',timeZone:'UTC'})}</th>`).join('')+'</tr></thead><tbody>'+state.data.locations.filter(l=>$('location').value==='all'||l.id===$('location').value).map(l=>'<tr><td>'+esc(l.label)+'</td>'+months.map(m=>{const r=monthly.find(r=>r.node_id===l.id&&r.period_id===m);if(!r)return '<td class="missing">—</td>';const f=r.negative_rate/max;return `<td style="background:rgb(${232-182*f},${240-134*f},${255-54*f});color:${f>.55?'white':'#34517a'}" title="${esc(l.label)} · ${m}: ${pct(r.negative_rate)}">${num(r.negative_rate*100,1)}%</td>`;}).join('')+'</tr>').join('')+'</tbody></table>';
}
function eventRows(){
  const d=state.data;let rows=selectRows(state.events==='live'?d.live_events:d.historical_events);
  if(state.events==='live'&&!$('include-retracted').checked)rows=rows.filter(r=>r.status==='active');
  if(state.events==='historical'&&$('event-month').value!=='all')rows=rows.filter(r=>new Intl.DateTimeFormat('en-CA',{year:'numeric',month:'2-digit',timeZone:'America/Los_Angeles'}).format(new Date(r.start_utc))===$('event-month').value);
  const sort=$('event-sort').value;
  return rows.sort((a,b)=>sort==='highest'?b.peak_lmp_usd_mwh-a.peak_lmp_usd_mwh:sort==='longest'?b.duration_minutes-a.duration_minutes:Date.parse(b.start_utc)-Date.parse(a.start_utc));
}
function events(){
  const d=state.data,live=state.events==='live',rows=eventRows(),total=live?d.summary.live_events_total:d.summary.historical_events_total;
  $('live-count').textContent=num(d.summary.active_live_events_total,0);$('history-count').textContent=num(d.summary.historical_events_total,0);
  document.querySelectorAll('[data-events]').forEach(b=>{const on=b.dataset.events===state.events;b.classList.toggle('selected',on);b.setAttribute('aria-selected',on);});
  $('event-month-group').hidden=live;$('retracted-control').hidden=!live;
  $('event-explainer').textContent=live?'Live records are individual five-minute intervals with LMP ≥ $200/MWh. A corrected source observation can retract an alert. Counts are not comparable to historical episode counts.':'Historical records join consecutive high-price intervals into episodes for each location. Duration and peak price describe the whole episode. Month filters use episode start in Pacific time.';
  $('event-table-title').textContent=live?'Live high-price intervals':'2025 high-price episodes';$('event-tag').textContent=live?'LIVE':'HISTORICAL';
  $('event-table-description').textContent=`Threshold: LMP ≥ $200/MWh. ${total>500?'Loaded '+(live?'latest':'highest-priced')+' 500 of '+num(total,0)+' records.':'All '+num(total,0)+' records loaded.'}`;
  state.page=Math.min(state.page,Math.max(0,Math.ceil(rows.length/10)-1));const start=state.page*10,shown=rows.slice(start,start+10);
  $('event-empty').hidden=!!rows.length;$('event-table-wrap').hidden=!rows.length;
  $('event-empty').innerHTML=live?'<h3>No matching live high-price intervals</h3><p>No active alerts match these filters in the loaded window. This is a valid result; historical examples are available in the 2025 episodes tab.</p>':'<h3>No episodes match these filters</h3><p>Choose another location or month to explore the historical records.</p>';
  $('event-rows').innerHTML=shown.map(r=>`<tr><td class="location-cell">${esc(loc(r.node_id).label)}</td><td>${esc(stamp(r.start_utc))}</td><td>${num(r.duration_minutes,0)} min</td><td>${money(r.peak_lmp_usd_mwh)}</td><td>${money(r.mean_lmp_usd_mwh)}</td><td><span class="status-tag ${live?esc(r.status):''}">${live?esc(r.status):'Historical'}</span></td></tr>`).join('');
  $('event-pagination-text').textContent=rows.length?`${start+1}–${Math.min(start+10,rows.length)} of ${num(rows.length,0)} matching records`:'0 matching records';
  $('previous-page').disabled=state.page===0;$('next-page').disabled=start+10>=rows.length;
}
function render(){
  if(!state.data)return;freshness();overview();risk();events();
  $('fetched').textContent='Atlas read · '+stamp(state.data.fetched_at_utc);
  $('deadline-note').textContent='Demo scheduled to stop · '+stamp(state.data.scheduled_stop_utc);
}
function view(name){state.view=name;document.querySelectorAll('.view').forEach(el=>el.hidden=el.id!==name+'-view');document.querySelectorAll('.nav-item').forEach(b=>{b.classList.toggle('active',b.dataset.view===name);if(b.dataset.view===name)b.setAttribute('aria-current','page');else b.removeAttribute('aria-current');});const labels={overview:['Market overview','See the latest price signal across California’s hubs and load areas.'],risk:['Risk history','A full year of price behavior, from negative prices to extreme spikes.'],events:['High-price events','Inspect actual live alerts and historical episodes without mixing their definitions.']};$('page-title').textContent=labels[name][0];$('page-description').textContent=labels[name][1];}
async function refresh(){
  if(state.busy)return;state.busy=true;$('refresh').disabled=true;
  try{const res=await fetch('api/snapshot',{cache:'no-store',signal:AbortSignal.timeout(30000)});if(!res.ok)throw Error('unavailable');const d=await res.json();if(d.schema_version!==1)throw Error('schema');const first=!state.data;state.data=d;state.networkFailed=false;if(first){$('location').innerHTML='<option value="all">All six locations</option>'+d.locations.map(l=>`<option value="${esc(l.id)}">${esc(l.label)} · ${esc(l.kind)}</option>`).join('');const months=Array.from({length:12},(_,i)=>`2025-${String(i+1).padStart(2,'0')}`);for(const m of months){const label=new Date(m+'-15T12:00:00Z').toLocaleString('en-US',{month:'long',year:'numeric',timeZone:'UTC'});$('risk-period').add(new Option(label,m));$('event-month').add(new Option(label,m));}}render();}
  catch(e){state.networkFailed=true;if(state.data)freshness();else{$('connection').textContent='Data temporarily unavailable';$('connection').className='connection error';$('notice').hidden=false;$('notice').textContent='Unable to load Atlas data. The page will retry automatically; you can also select Refresh.';}}
  finally{state.busy=false;$('refresh').disabled=false;}
}
function csv(kind){if(!state.data)return;let rows=kind==='prices'?selectRows(state.data.latest_prices):kind==='risk'?riskRows():eventRows();if(!rows.length)return;rows=rows.map(r=>{const o={};Object.entries(r).forEach(([k,v])=>{if(v&&typeof v==='object')Object.entries(v).forEach(([a,b])=>o[k+'_'+a]=b);else o[k]=v;});return o;});const cols=[...new Set(rows.flatMap(Object.keys))],quote=v=>'"'+String(v??'').replace(/"/g,'""')+'"';const content=[cols.map(quote).join(','),...rows.map(r=>cols.map(k=>quote(r[k])).join(','))].join('\r\n');const url=URL.createObjectURL(new Blob([content],{type:'text/csv;charset=utf-8'}));const a=document.createElement('a');a.href=url;a.download=`caiso-${kind}-${new Date().toISOString().slice(0,10)}.csv`;a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);}
document.querySelectorAll('[data-view]').forEach(b=>b.addEventListener('click',()=>view(b.dataset.view)));
document.querySelectorAll('[data-events]').forEach(b=>b.addEventListener('click',()=>{state.events=b.dataset.events;state.page=0;if(state.data)events();}));
['location','timezone','risk-period','risk-metric','event-month','event-sort','include-retracted'].forEach(id=>$(id).addEventListener('change',()=>{state.page=0;render();}));
$('previous-page').addEventListener('click',()=>{state.page--;events();});$('next-page').addEventListener('click',()=>{state.page++;events();});
['prices','risk','events'].forEach(k=>$('export-'+k).addEventListener('click',()=>csv(k)));
$('refresh').addEventListener('click',refresh);setInterval(refresh,60000);setInterval(freshness,15000);refresh();
