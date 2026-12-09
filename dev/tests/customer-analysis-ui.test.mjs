import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
const source=fs.readFileSync(new URL('../../monitor/customer_analysis.js',import.meta.url),'utf8');
const panelSource=fs.readFileSync(new URL('../../monitor/customer_analysis_panels.js',import.meta.url),'utf8');
function harness(){
  const elements=new Map(),requests=[],events=new Map(),charts=[];
  class Element{
    constructor(id=''){this.id=id;this.value='';this.hidden=false;this.attributes={};this.classes=new Set();this.classList={add:x=>this.classes.add(x),remove:x=>this.classes.delete(x)};this.textContent='';}
    set innerHTML(value){this.html=value;for(const m of value.matchAll(/id="([^"]+)"/g))if(!elements.has(m[1]))elements.set(m[1],new Element(m[1]));}
    get innerHTML(){return this.html||'';}
    get options(){return [...this.innerHTML.matchAll(/<option value="([^"]*)"/g)].map(m=>({value:m[1]}));}
    appendChild(el){elements.set(el.id,el);}
    setAttribute(k,v){this.attributes[k]=String(v);}
  }
  for(const id of ['tab-usage','usageAnalysisEntry','usageDetailAnalysisEntry','usageSearch','usageRangeInput'])elements.set(id,new Element(id));
  const legacySearch=elements.get('usageSearch');legacySearch.value='unchanged search';
  const document={readyState:'complete',getElementById:id=>elements.get(id),createElement:()=>new Element()};
  const group={id:901,name:'示例集团'},user={user_id:9001,group_id:901,username:'DEMO_<script>alert(1)</script>'};
  let pending=[],lastCore=null;
  function response(data,status=200){return {ok:status>=200&&status<300,status,json:async()=>data};}
  const fetch=(url,options)=>{
    requests.push({url,options});
    if(url==='/usage/groups')return Promise.resolve(response({groups:[group]}));
    if(url==='/usage/users')return Promise.resolve(response({users:[user]}));
    if(url.startsWith('/usage/analysis/details?')){if(/part=extra/.test(url)&&lastCore)return lastCore;if(pending.length)return lastCore=pending.shift()(url,options);return Promise.resolve(response(bundle(report(3))));}
    if(url.startsWith('/usage/analysis/overview?'))return Promise.resolve(response({through:1795622400,window:{current_window:{from:1795536000,to:1795622400},baseline_window:{from:1795449600,to:1795536000}},rows:[]}));
    if(url.startsWith('/usage/analysis?')){if(pending.length)return pending.shift()(url,options);return Promise.resolve(response({members:[user],report:report(3)}));}
    throw Error('unexpected route '+url);
  };
  const window={scrollY:120,scrollTo:()=>{},addEventListener:(n,f)=>events.set(n,f)};
  const echarts={init:el=>{const c={id:el.id,events:{},updates:0,setOption(o){this.option=o;this.updates++;},on(n,f){this.events[n]=f;},off(n){delete this.events[n];},dispose(){this.disposed=true;},resize(){}};charts.push(c);return c;}};
  window.echarts=echarts;
  const context={document,window,fetch,AbortController,URLSearchParams,setTimeout,clearTimeout,DOMException,Date,Number,String,Math,Promise,Set,console,echarts,usageFilterGid:901,usageDetail:null,getComputedStyle:()=>({getPropertyValue:k=>({'--text':'#e2e8f0','--text-muted':'#94a3b8','--border':'#303246'}[k]||'')})};
  vm.createContext(context);vm.runInContext(panelSource,context);vm.runInContext(source,context);
  elements.get('caGrain').value='hour';elements.get('caBaseline').value='previous';elements.get('caHour').value='0';
  return {get:id=>elements.get(id),requests,events,charts,legacySearch,pending,context};
}
function report(n,available=true){const w={from:1795536000,to:1795539600},v={available,totals:available?{requests:n,tokens:n*100,consume_quota:n*500000,refund_quota:0}:null};return {plan:{grain:'hour',baseline:'previous',through:w.to},points:[{label:'00:00',current_window:w,baseline_window:{from:w.from-86400,to:w.to-86400},current:v,baseline_value:v,money_change_percent:available?0:null}]};}
function bundle(r){const p=r.points.at(-1),daily=Array.from({length:14},(_,i)=>({...p,label:'day '+i,current_window:{from:1795536000-(13-i)*86400,to:1795622400-(13-i)*86400}}));return {report:r,focus:p,version:'synthetic-version-1',members:[{}],window:p.current_window,baseline_window:p.baseline_window,daily:{points:daily},heat:{points:[]},changes:{summary:p,rows:{account:[],model:[],group:[],channel:[]}},breakdown:{available:false,reason:'fixture missing'},quality:{available:false,reason:'fixture missing'},baseline_quality:{available:false,reason:'fixture missing'}};}
const tick=()=>new Promise(resolve=>setImmediate(resolve));

test('quality distinguishes missing sides, empty attempts and no latency observations',async()=>{
 const h=harness(),D=h.context.window.customerAnalysisDisplay;
 assert.equal(D.change(null,0),'本期资料不足，无法比较');
 assert.equal(D.change(0,null),'对照资料不足，无法比较');
 assert.equal(D.change(null,null),'本期与对照资料均不足');
 assert.equal(D.change(0,0),'持平');
 const data=bundle(report(0));
 const zero={available:true,attempts:0,success:0,failed:0,anomaly:0,peak_usage_rpm:0,peak_attempt_rpm:0,peak_tpm:0,frt_available:true,frt_observed:0,frt_p95:null};
 data.quality=zero;data.baseline_quality=zero;
 h.pending.push(()=>Promise.resolve({ok:true,json:async()=>data}));
 await h.get('usageAnalysisEntry').onclick();
 assert.match(h.get('caQualityCards').innerHTML,/无有效观测/);
 assert.match(h.get('caQualityCards').innerHTML,/无请求 · 不适用/);
 assert.doesNotMatch(h.get('caQualityCards').innerHTML,/未取得|资料不足/);
 data.quality={available:false,reason:'synthetic gap'};
 h.pending.push(()=>Promise.resolve({ok:true,json:async()=>data}));
 await h.get('caApply').onclick();
 assert.match(h.get('caQualityCards').innerHTML,/本期资料不足，无法比较/);
 assert.doesNotMatch(h.get('caQualityCards').innerHTML,/对照资料不足|对照 未取得/);
});

test('full-day labels avoid half-open date ambiguity without changing windows',()=>{
 const D=harness().context.window.customerAnalysisDisplay;
 const start=Date.parse('2026-11-24T00:00:00+08:00')/1000;
 assert.equal(D.range({from:start,to:start+86400}),'2026-11-24 全天');
 assert.equal(D.range({from:start,to:start+3600}),'2026-11-24 00:00 → 2026-11-24 01:00');
});

test('analysis is lazy, scoped and preserves old page context',async()=>{
  const h=harness();assert.equal(h.requests.length,0);
  await h.get('usageAnalysisEntry').onclick();
  assert.equal(h.requests.length,4);assert.match(h.requests[2].url,/group_id=901/);assert.match(h.requests[2].url,/\/usage\/analysis\/details\?.*part=core/);assert.match(h.requests[3].url,/part=extra/);
  assert.equal(h.get('caResults').hidden,false);assert.match(h.get('caRows').innerHTML,/¥3\.00/);
  assert.match(h.get('caUser').innerHTML,/&lt;script&gt;/);assert.doesNotMatch(h.get('caUser').innerHTML,/<script>/);
  assert.equal(h.legacySearch.value,'unchanged search');
  const count=h.requests.length;h.get('caMetric').value='tokens';h.get('caMetric').onchange();assert.equal(h.requests.length,count);
  h.get('caBack').onclick();assert.equal(h.get('usageAnalysisView').hidden,true);assert.equal(h.get('tab-usage').classes.has('ca-active'),false);assert.equal(h.legacySearch.value,'unchanged search');assert.equal(h.charts.at(-1).disposed,true);
});

test('out-of-order responses cannot render the previous filter',async()=>{
  const h=harness();await h.get('usageAnalysisEntry').onclick();let resolveOld,resolveNew;
  h.pending.push(()=>new Promise(r=>resolveOld=r),()=>new Promise(r=>resolveNew=r));
  h.get('caBaseline').value='week';h.get('caBaseline').onchange();await tick();const old=h.requests.at(-1);
  h.get('caDate').value='2026-11-24';h.get('caDate').onchange();await tick();assert.equal(old.options.signal.aborted,true);
  resolveNew({ok:true,status:200,json:async()=>bundle(report(22))});await tick();
  resolveOld({ok:true,status:200,json:async()=>bundle(report(11))});await tick();
  assert.match(h.get('caRows').innerHTML,/¥22\.00/);assert.doesNotMatch(h.get('caRows').innerHTML,/¥11\.00/);
});

test('unavailable values stay null and empty selection aborts work',async()=>{
  const h=harness();h.pending.push(()=>Promise.resolve({ok:true,status:200,json:async()=>bundle(report(0,false))}));
  await h.get('usageAnalysisEntry').onclick();assert.match(h.get('caRows').innerHTML,/未取得/);
  assert.equal(h.charts.findLast(c=>c.id==='caChart').option.series[0].data[0],null);
  h.get('caGroup').value='';h.get('caGroup').onchange();await tick();assert.equal(h.get('caResults').hidden,true);assert.equal(h.get('usageAnalysisView').attributes['aria-busy'],'false');assert.equal(h.get('caOverview').hidden,false);
});

test('theme and navigation clean up only this analysis',async()=>{
  const h=harness();await h.get('usageAnalysisEntry').onclick();const old=h.charts.findLast(c=>c.id==='caChart'),daily=h.charts.findLast(c=>c.id==='caDailyChart'),updates=daily.updates;
  h.events.get('monitor-theme-change')();assert.equal(old.disposed,true);assert.equal(daily.updates,updates+1);assert.equal(daily.disposed,undefined);
  h.events.get('monitor:navigate')({detail:{tab:'channels'}});assert.equal(h.get('usageAnalysisView').hidden,true);assert.equal(h.legacySearch.value,'unchanged search');
  assert.equal(daily.disposed,true);
});

test('source exposes all grains, no polling or mutating requests',()=>{
  for(const grain of ['minute','5minute','15minute','hour','day','week','month'])assert.ok(source.includes('value="'+grain+'"'));
  assert.doesNotMatch(source,/setInterval|method\s*:\s*['"](?:POST|PUT|DELETE)|https?:\/\//);
  const ignore=fs.readFileSync(new URL('../../.dockerignore',import.meta.url),'utf8');assert.ok(ignore.includes('!internal/customeranalysis/*.go'));
});

test('visual layout stays scoped and keeps detailed data accessible',async()=>{
  const h=harness();await h.get('usageAnalysisEntry').onclick();
  const markup=h.get('usageAnalysisView').innerHTML;
  assert.match(markup,/class="ca-filter-bar"/);
  assert.match(markup,/<details class="ca-data"><summary>查看时段明细<\/summary>/);
  assert.match(markup,/id="caRows"/);
  assert.match(markup,/<details class="ca-method">/);
  assert.match(h.get('caContext').textContent,/示例集团/);
  const css=fs.readFileSync(new URL('../../monitor/customer_analysis.css',import.meta.url),'utf8');
  assert.match(css,/#usageAnalysisView \.g-link\{[^}]*border:0;[^}]*background:none/);
  assert.match(css,/:root\[data-theme="light"\] #usageAnalysisView/);
  assert.match(css,/@media\(max-width:620px\)/);
  assert.match(css,/#usageAnalysisView \[hidden\],#usageAnalysisView\[hidden\]\{display:none!important\}/);
  const chart=h.charts.findLast(c=>c.id==='caChart');
  assert.equal(chart.option.grid.containLabel,true);
  assert.equal(chart.option.series[0].itemStyle.color,'#d8b77a');
  assert.equal(chart.option.series[1].lineStyle.type,'dashed');
  assert.equal(chart.option.tooltip.textStyle.color,'#e2e8f0');
});

test('workday and explicit-date baselines reach the server and hide for macro grains',async()=>{
 const h=harness();await h.get('usageAnalysisEntry').onclick();
 h.get('caDate').value='2026-12-08';
 h.get('caBaseline').value='workday';h.get('caBaseline').onchange();await tick();
 assert.match(h.requests.at(-1).url,/baseline=workday/);assert.equal(h.get('caBaselineDate').hidden,true);
 h.get('caBaseline').value='date';h.get('caBaseline').onchange();await tick();
 assert.equal(h.get('caBaselineDate').hidden,false);assert.equal(h.get('caBaselineDate').value,'2026-12-07','defaults to the day before the viewed date');
 assert.match(h.requests.at(-1).url,/baseline=date%3A2026-12-07/);
 h.get('caBaselineDate').value='2026-12-04';h.get('caBaselineDate').onchange();await tick();
 assert.match(h.requests.at(-1).url,/baseline=date%3A2026-12-04/);
 h.get('caGrain').value='month';h.get('caGrain').onchange();await tick();
 assert.equal(h.get('caBaselineDate').hidden,true);assert.match(h.requests.at(-1).url,/baseline=previous/);
 h.get('caGrain').value='hour';h.get('caGrain').onchange();await tick();
 assert.equal(h.get('caBaseline').value,'date');assert.equal(h.get('caBaselineDate').hidden,false);assert.match(h.requests.at(-1).url,/baseline=date%3A2026-12-04/);
});

test('core result shows first; heat and quality wait for the extra part of the same version',async()=>{
 const h=harness(),oldFetch=h.context.fetch,core=bundle(report(4));let release;
 const extra={...bundle(report(4)),version:'synthetic-version-2'};
 h.context.fetch=async(url,opt)=>{if(/part=extra/.test(url)){await new Promise(ok=>{release=ok;});return {ok:true,status:200,json:async()=>extra};}if(url.startsWith('/usage/analysis/details?'))return {ok:true,status:200,json:async()=>core};return oldFetch(url,opt);};
 const done=h.get('usageAnalysisEntry').onclick();for(let i=0;i<10&&!release;i++)await tick();
 assert.equal(h.get('caResults').hidden,false,'core result is visible before the extra part');
 assert.match(h.get('caHeat').innerHTML,/正在读取/);assert.match(h.get('caQualityRange').textContent,/正在读取/);
 release();await done;
 assert.match(h.get('caHeat').innerHTML,/汇总版本刚刚更新/,'a part from another version is not mixed in');
 assert.match(h.get('caQualityRange').textContent,/汇总版本刚刚更新/);
});

test('week/month controls show their actual baseline and restore daily choice',async()=>{
 const h=harness();await h.get('usageAnalysisEntry').onclick();
 h.get('caBaseline').value='week';h.get('caGrain').value='month';h.get('caGrain').onchange();await tick();
 assert.equal(h.get('caBaseline').disabled,true);assert.equal(h.get('caBaseline').value,'previous_month_same_progress');assert.match(h.requests.at(-1).url,/baseline=previous/);
 h.get('caGrain').value='week';h.get('caGrain').onchange();await tick();assert.equal(h.get('caBaseline').value,'previous_7_days');
 h.get('caGrain').value='hour';h.get('caGrain').onchange();await tick();assert.equal(h.get('caBaseline').disabled,false);assert.equal(h.get('caBaseline').value,'week');
});

test('history, focus, reset and account change use the same assembled endpoint',async()=>{
 const h=harness();await h.get('usageAnalysisEntry').onclick();
 const count=h.requests.length;h.get('caDays').value='14';h.get('caDays').onchange();await tick();assert.equal(h.requests.length,count);
 h.charts.findLast(c=>c.id==='caChart').events.click({dataIndex:0});await tick();assert.match(h.requests.at(-1).url,/point=0/);assert.equal(h.get('caResetFocus').hidden,false);
 h.get('caResetFocus').onclick();await tick();assert.doesNotMatch(h.requests.at(-1).url,/point=/);
 assert.equal(h.requests.filter(r=>r.url.startsWith('/usage/analysis?')).length,0);
 h.get('caMetric').value='tokens';h.get('caMetric').onchange();assert.match(h.get('caTableHead').innerHTML,/Tokens/);
});

test('token-detail entry explicitly states the broader account scope',async()=>{
 const h=harness();h.context.usageDetail={type:'token',uid:9001,id:123};await h.get('usageDetailAnalysisEntry').onclick();
 assert.equal(h.get('caScopeNotice').hidden,false);assert.match(h.get('caScopeNotice').textContent,/全部令牌/);assert.match(h.requests.at(-1).url,/user_id=9001/);assert.doesNotMatch(h.requests.at(-1).url,/token_id=/);
});

test('zero, equal, new, unknown and negative-base comparisons are distinct',()=>{
 const d=harness().context.window.customerAnalysisDisplay;
 const p=(a,b)=>{const q=report(1).points[0];q.current.totals={requests:a,tokens:a*100};q.baseline_value={available:true,totals:{requests:b,tokens:b*100}};return q;};
 assert.equal(d.assess(p(0,0)),'两期均无使用');assert.equal(d.assess(p(2,2)),'使用持平');assert.equal(d.assess(p(2,0)),'新增使用');assert.equal(d.assess(p(1,2)),'请求与 Tokens 均下降');
 assert.equal(d.change(0,0),'持平');assert.match(d.change(2,0),/新增/);assert.match(d.change(2,-1),/负基数/);assert.match(d.change(null,0),/不足/);
 const unknown=p(0,0);unknown.baseline_value.available=false;assert.equal(d.assess(unknown),'资料待补齐');
});

test('overview searches linked account names and labels unchanged usage correctly',async()=>{
 const h=harness(),oldFetch=h.context.fetch;h.context.usageFilterGid=null;
 h.context.fetch=async(url,opt)=>url.startsWith('/usage/analysis/overview?')?{ok:true,status:200,json:async()=>({through:1795622400,window:report(3).points[0],rows:[{group_id:901,name:'示例集团',members:1,point:report(3).points[0]}]})}:oldFetch(url,opt);
 await h.get('usageAnalysisEntry').onclick();assert.match(h.get('caOverviewRows').innerHTML,/使用持平/);assert.doesNotMatch(h.get('caOverviewRows').innerHTML,/变化不同步/);
 h.get('caOverviewSearch').value='DEMO_';h.get('caOverviewSearch').oninput();assert.match(h.get('caOverviewRows').innerHTML,/示例集团/);
 h.get('caOverviewSearch').value='no-match';h.get('caOverviewSearch').oninput();assert.match(h.get('caOverviewRows').innerHTML,/没有符合/);
});

test('change attribution retains removed items, ranks declines and does not divide by net drop',async()=>{
 const h=harness(),oldFetch=h.context.fetch,p=n=>{const v=report(n).points[0].current;return v;},pair=report(1).points[0];
 const make=(a,b)=>({...pair,current:p(a),baseline_value:p(b)});
 const d=bundle(report(60));d.focus=make(60,100);d.changes={summary:d.focus,rows:{account:[{key:'old',label:'removed',point:make(0,100)},{key:'new',label:'added',point:make(60,0)}]}};
 h.context.fetch=async(url,opt)=>url.startsWith('/usage/analysis/details?')?{ok:true,status:200,json:async()=>d}:oldFetch(url,opt);
 await h.get('usageAnalysisEntry').onclick();let html=h.get('caBreakRows').innerHTML;
 assert.ok(html.indexOf('removed')<html.indexOf('added'));assert.match(html,/100\.0%/);assert.doesNotMatch(html,/250\.0%/);assert.match(html,/新增/);
 h.get('caBreakSort').value='increase';h.get('caBreakSort').onchange();html=h.get('caBreakRows').innerHTML;assert.ok(html.indexOf('added')<html.indexOf('removed'));
 assert.match(h.get('caScopeRange').textContent,/对照/);
});

test('version conflict never displays an old or partially updated report',async()=>{
 const h=harness();await h.get('usageAnalysisEntry').onclick();const conflict=()=>Promise.resolve({ok:false,status:409,json:async()=>({error:'版本已更新，请重读'})});h.pending.push(conflict,conflict);
 h.get('caApply').onclick();await tick();await tick();assert.equal(h.get('caResults').hidden,true);assert.match(h.get('caStatus').textContent,/版本已更新/);
});

test('quality compares attempt percentages in percentage points and preserves P95 intervals',async()=>{
 const h=harness(),oldFetch=h.context.fetch,d=bundle(report(80));
 d.quality={available:true,attempts:100,success:80,failed:20,anomaly:0,usage_requests:80,frt_available:true,frt_observed:80,frt_p95:{lower_ms:0,upper_ms:500},peak_usage_rpm:10,peak_attempt_rpm:15,peak_tpm:1000};
 d.baseline_quality={...d.quality,success:95,failed:5,frt_observed:95,frt_p95:{lower_ms:10000,upper_ms:null}};
 h.context.fetch=async(url,opt)=>url.startsWith('/usage/analysis/details?')?{ok:true,status:200,json:async()=>d}:oldFetch(url,opt);
 await h.get('usageAnalysisEntry').onclick();const html=h.get('caQualityCards').innerHTML;
 assert.match(html,/20\.00%/);assert.match(html,/5\.00%/);assert.match(html,/\+15\.00 个百分点/);assert.match(html,/0–0\.5 秒/);assert.match(html,/&gt;10 秒/);
 assert.match(h.get('caQualitySignal').textContent,/不能据此认定/);assert.doesNotMatch(html,/最终失败率.*20/);
});

test('chart-component failure keeps numerical data and explains the fallback',async()=>{
 const h=harness();h.context.window.echarts=undefined;await h.get('usageAnalysisEntry').onclick();assert.match(h.get('caRows').innerHTML,/¥3\.00/);assert.match(h.get('caDailyChart').textContent,/图表组件未加载/);assert.equal(h.get('caResults').hidden,false);
});

test('7/14 switches only the existing daily chart and preserves focus, other panels and version',async()=>{
 const h=harness();await h.get('usageAnalysisEntry').onclick();
 h.charts.findLast(c=>c.id==='caChart').events.click({dataIndex:0});await tick();
 const main=h.charts.findLast(c=>c.id==='caChart'),daily=h.charts.findLast(c=>c.id==='caDailyChart'),requests=h.requests.length,charts=h.charts.length,updates=main.updates;
 const preserved=['caSummary','caHeat','caBreakRows','caQualityCards'].map(id=>h.get(id).innerHTML),scope=h.get('caScopeRange').textContent,status=h.get('caStatus').textContent;
 assert.equal(daily.option.xAxis.data.length,7);
 for(const days of ['14','7','14']){h.get('caDays').value=days;h.get('caDays').onchange();await tick();assert.equal(daily.option.xAxis.data.length,Number(days));}
 assert.equal(h.requests.length,requests);assert.equal(h.charts.length,charts);assert.equal(main.updates,updates);assert.equal(main.disposed,undefined);assert.equal(daily.disposed,undefined);
 assert.deepEqual(['caSummary','caHeat','caBreakRows','caQualityCards'].map(id=>h.get(id).innerHTML),preserved);assert.equal(h.get('caScopeRange').textContent,scope);assert.equal(h.get('caStatus').textContent,status);
 assert.equal(h.get('caResetFocus').hidden,false);assert.equal(h.get('caResults').hidden,false);assert.equal(h.get('usageAnalysisView').attributes['aria-busy'],'false');
});

test('day-window selection during an in-flight query does not cancel or restart it',async()=>{
 const h=harness();let resolve;h.pending.push(()=>new Promise(r=>resolve=r));const opened=h.get('usageAnalysisEntry').onclick();await tick();
 const count=h.requests.length,last=h.requests.at(-1);h.get('caDays').value='14';h.get('caDays').onchange();assert.equal(h.requests.length,count);assert.equal(last.options.signal.aborted,false);
 resolve({ok:true,status:200,json:async()=>bundle(report(3))});await opened;assert.equal(h.charts.findLast(c=>c.id==='caDailyChart').option.xAxis.data.length,14);
});

test('entry buttons are visible primary actions and direction colors respect metric meaning',async()=>{
 const page=fs.readFileSync(new URL('../../monitor/page.html',import.meta.url),'utf8'),css=fs.readFileSync(new URL('../../monitor/customer_analysis.css',import.meta.url),'utf8');
 for(const id of ['usageAnalysisEntry','usageDetailAnalysisEntry'])assert.match(page,new RegExp('class="btn ca-entry" id="'+id+'"[^>]*>.*用量分析'));
 assert.match(css,/#usageAnalysisEntry,#usageDetailAnalysisEntry\{[^}]*background:var\(--accent\)[^}]*font-weight:600/);
 const h=harness(),D=h.context.window.customerAnalysisDisplay;
 assert.equal(D.tone(2,1),'ca-positive');assert.equal(D.tone(1,2),'ca-negative');assert.equal(D.tone(2,1,true),'ca-negative');assert.equal(D.tone(1,2,true),'ca-positive');assert.equal(D.tone(0,0),'');assert.equal(D.tone(null,0),'');
 const old=h.context.fetch,r=report(2),base=report(1).points[0].current;r.points[0].baseline_value=base;
 h.context.fetch=async(url,opt)=>url.startsWith('/usage/analysis/details?')?{ok:true,status:200,json:async()=>bundle(r)}:old(url,opt);
 await h.get('usageAnalysisEntry').onclick();assert.match(h.get('caSummary').innerHTML,/ca-delta ca-positive[^>]*>↑ \+100\.0%/);
 assert.match(h.get('caRows').innerHTML,/ca-right ca-positive[^>]*>\+¥1\.00/);
});

test('missing quality shows its source reason and never becomes a zero error rate',async()=>{
 const h=harness(),old=h.context.fetch,d=bundle(report(3));
 d.quality={available:false,reason:'请求质量已核验范围为 2026-11-25 00:00 → 2026-11-26 00:00；所选时段超出该范围'};
 d.baseline_quality={available:false,reason:'请求质量分钟投影尚未对平'};
 h.context.fetch=async(url,opt)=>url.startsWith('/usage/analysis/details?')?{ok:true,status:200,json:async()=>d}:old(url,opt);
 await h.get('usageAnalysisEntry').onclick();
 assert.match(h.get('caQualityRange').textContent,/本期：请求质量已核验范围为/);
 assert.match(h.get('caQualityRange').textContent,/对照：请求质量分钟投影尚未对平/);
 assert.doesNotMatch(h.get('caQualityCards').innerHTML,/0\.00%|NaN|undefined/);
 assert.match(h.get('caQualitySignal').textContent,/资料或尝试基数不足/);
});

test('malformed and unavailable responses hide stale data and permit a clean retry',async()=>{
 const h=harness();await h.get('usageAnalysisEntry').onclick();
 for(const response of [{ok:false,status:502,json:async()=>{throw Error('bad JSON');}},{ok:false,status:503,json:async()=>({error:'查询繁忙，请稍后重试'})}]){
  h.pending.push(()=>Promise.resolve(response));h.get('caApply').onclick();await tick();
  assert.equal(h.get('caResults').hidden,true);assert.equal(h.get('usageAnalysisView').attributes['aria-busy'],'false');
  assert.match(h.get('caStatus').textContent,/请稍后重试/);
  h.get('caApply').onclick();await tick();assert.equal(h.get('caResults').hidden,false);assert.match(h.get('caSummary').innerHTML,/¥3\.00/);
 }
});

test('daily chart clicks after a 7/14 switch use the newly displayed date',async()=>{
 const h=harness();await h.get('usageAnalysisEntry').onclick();
 h.get('caDays').value='14';h.get('caDays').onchange();
 const chart=h.charts.findLast(c=>c.id==='caDailyChart');chart.events.click({dataIndex:0});await tick();
 const first=bundle(report(3)).daily.points[0].current_window.from;
 const expected=new Date((first+28800)*1000).toISOString().slice(0,10);
 assert.equal(new URLSearchParams(h.requests.at(-1).url.split('?')[1]).get('date'),expected);
 assert.equal(h.get('caGrain').value,'hour');
});

test('today without a sealed hour falls back to the suggested previous day once',async()=>{
 const h=harness(),oldFetch=h.context.fetch,d=bundle(report(80)),seen=[];
 h.context.fetch=async(url,opt)=>{if(url.startsWith('/usage/analysis/details?')){seen.push(new URLSearchParams(url.split('?')[1]).get('date'));return seen.length===1?{ok:false,status:503,json:async()=>({error:'今天还没有',code:'today_not_ready',suggested_date:'2026-01-01'})}:{ok:true,status:200,json:async()=>d};}return oldFetch(url,opt);};
 await h.get('usageAnalysisEntry').onclick();
 assert.equal(seen.length,3);assert.equal(seen[1],'2026-01-01');assert.equal(seen[2],'2026-01-01','extra part follows the fallback date');assert.equal(h.get('caDate').value,'2026-01-01');
 assert.equal(h.get('caResults').hidden,false);assert.match(h.get('caStatus').textContent,/已改为查看 2026-01-01/);
});

test('busy 503 waits the Retry-After hint and retries once',async()=>{
 const h=harness(),oldFetch=h.context.fetch,d=bundle(report(80));let n=0;
 h.context.fetch=async(url,opt)=>{if(url.startsWith('/usage/analysis/details?')){n++;return n===1?{ok:false,status:503,headers:{get:k=>k==='Retry-After'?'1':null},json:async()=>({error:'繁忙'})}:{ok:true,status:200,json:async()=>d};}return oldFetch(url,opt);};
 await h.get('usageAnalysisEntry').onclick();
 assert.equal(n,3,'busy retry once, then the extra part');assert.equal(h.get('caResults').hidden,false);
});

function overviewRow(gid,name,reqNow,reqBefore,activity){
 const t=n=>({requests:n,tokens:n*10,consume_quota:n*500000,refund_quota:0}),w={from:1795536000,to:1795622400},b={from:1795449600,to:1795536000};
 return {group_id:gid,name,members:1,activity,point:{current_window:w,baseline_window:b,current:{available:true,totals:t(reqNow)},baseline_value:{available:true,totals:t(reqBefore)},request_change_percent:reqBefore>0?(reqNow/reqBefore-1)*100:null,token_change_percent:reqBefore>0?(reqNow/reqBefore-1)*100:null,money_change_percent:reqBefore>0?(reqNow/reqBefore-1)*100:null}};
}
function exportCapture(h){
 const out={};h.context.Blob=class{constructor(parts){out.text=parts.join('');}};h.context.URL={createObjectURL:()=>'blob:x',revokeObjectURL(){}};
 h.context.document.body={appendChild(){}};const make=h.context.document.createElement;h.context.document.createElement=()=>{const e=make();e.click=()=>{out.name=e.download;};e.remove=()=>{};return e;};
 return out;
}

test('overview period, attention flags, last use and CSV export',async()=>{
 const h=harness(),oldFetch=h.context.fetch,urls=[];
 const act=(idle,last)=>({available:true,used:true,last_active_ts:last,precision:'day',first_day_ts:1790000000,history_from_ts:1780000000,through_ts:1795622400,idle_days:idle});
 const data={through:1795622400,period:'week',window:{current_window:{from:1795536000,to:1795622400},baseline_window:{from:1795449600,to:1795536000}},rows:[overviewRow(1,'稳定客户',100,100,act(0,1795536000)),overviewRow(2,'掉量客户',50,100,act(0,1795536000)),overviewRow(3,'沉默客户',0,0,act(5,1795104000)),overviewRow(4,'小客户',1,10,act(0,1795536000))]};
 h.context.fetch=async(url,opt)=>{if(url.startsWith('/usage/analysis/overview?')){urls.push(url);return {ok:true,status:200,json:async()=>data};}return oldFetch(url,opt);};
 await h.get('usageAnalysisEntry').onclick();h.get('caGroup').value='';h.get('caOverviewPeriod').value='week';await h.get('caOverviewPeriod').onchange();await tick();
 assert.match(urls.at(-1),/period=week/);
 let html=h.get('caOverviewRows').innerHTML;
 assert.match(h.get('caOverviewRange').textContent,/近7天对比前7天.*2 家需要关注/);
 assert.match(html,/请求降 50%/);assert.match(html,/5 天未用/);assert.doesNotMatch(html,/请求降 90%/,'baseline under 20 requests is not flagged');
 h.get('caAttentionOnly').checked=true;h.get('caAttentionOnly').onchange();html=h.get('caOverviewRows').innerHTML;
 assert.match(html,/掉量客户/);assert.match(html,/沉默客户/);assert.doesNotMatch(html,/稳定客户/);
 h.get('caAttentionOnly').checked=false;h.get('caOverviewSort').value='idle';h.get('caOverviewSort').onchange();html=h.get('caOverviewRows').innerHTML;
 assert.ok(html.indexOf('沉默客户')<html.indexOf('稳定客户'));
 const cap=exportCapture(h);h.get('caOverviewExport').onclick();
 assert.match(cap.name,/^客户总览-week-/);assert.ok(cap.text.startsWith('﻿客户,账号数'));assert.match(cap.text,/沉默客户,1,0\.00,0\.00,,0,0,,0,0,,\d{4}-\d{2}-\d{2},5,5 天未用/);
});

test('details show activity, token split, token dimension reason and 90-day daily slice',async()=>{
 const h=harness(),oldFetch=h.context.fetch,d=bundle(report(80));
 d.activity={available:true,used:true,last_active_ts:1795536000,precision:'day',first_day_ts:1780000000,history_from_ts:1780000000,through_ts:1795622400,idle_days:2};
 const p=d.focus,row=(key,label,split)=>({key,label,point:p,split,baseline_split:split});
 d.daily={points:Array.from({length:90},(_,i)=>({...p,label:'d'+i,current_window:{from:1795536000-(89-i)*86400,to:1795622400-(89-i)*86400}}))};
 d.changes={summary:p,summary_split:{input_tokens:6000,output_tokens:2000},split_available:true,token_dimension:true,rows:{account:[row('1','acc',{input_tokens:6000,output_tokens:2000})],model:[],group:[],channel:[],token:[row('11','prod（acc）',{input_tokens:6000,output_tokens:2000})]}};
 h.context.fetch=async(url,opt)=>url.startsWith('/usage/analysis/details?')?{ok:true,status:200,json:async()=>d}:oldFetch(url,opt);
 await h.get('usageAnalysisEntry').onclick();
 assert.match(h.get('caActivity').textContent,/已 2 天未用.*本地数据起点/);
 assert.match(h.get('caSummary').innerHTML,/输入 6,000 · 输出 2,000/);
 h.get('caDimension').value='token';h.get('caDimension').onchange();
 assert.match(h.get('caBreakRows').innerHTML,/prod（acc）/);assert.match(h.get('caBreakHead').innerHTML,/输入 \/ 输出/);
 const cap=exportCapture(h);h.get('caBreakExport').onclick();assert.match(cap.name,/^变化来源-令牌-/);assert.match(cap.text,/prod（acc）,80,80,8000,8000,80\.00,80\.00,6000,2000,6000,2000/);
 d.changes={...d.changes,token_dimension:false,split_available:false,summary_split:null,dimension_reason:'分钟粒度的记录不区分令牌'};
 h.get('caApply').onclick();await tick();await tick();h.get('caDimension').value='token';h.get('caDimension').onchange();
 assert.match(h.get('caBreakRows').innerHTML,/分钟粒度的记录不区分令牌/);
 h.get('caDays').value='90';h.get('caDays').onchange();
 const chart=h.charts.findLast(c=>c.id==='caDailyChart');assert.equal(chart.option.series[0].data.length,90);assert.equal(chart.option.series[0].label.show,false);
});
test('an all-missing heat map shows the retention reason instead of a grey grid',async()=>{
 const h=harness(),data=bundle(report(5));
 data.heat={points:Array.from({length:168},(_,i)=>({label:'h'+i,current_window:{from:1795536000+i*3600,to:1795539600+i*3600},current:{available:false,totals:null}}))};
 data.heat_reason='小时明细只保留最近 8 天，所选日期的忙闲分布无法显示；日用量和各维度分布不受影响';
 h.pending.push(()=>Promise.resolve({ok:true,json:async()=>data}));
 await h.get('usageAnalysisEntry').onclick();
 assert.match(h.get('caHeat').innerHTML,/只保留最近 8 天/);
 assert.doesNotMatch(h.get('caHeat').innerHTML,/ca-heat-cell/);
 assert.equal(h.get('caHeatScale').innerHTML,'');
});

test('partially verified today shows the cut quality windows and the cut-off note',async()=>{
 const h=harness(),oldFetch=h.context.fetch,d=bundle(report(80));
 const cur={from:d.window.from,to:d.window.from+13*3600},base={from:d.baseline_window.from,to:d.baseline_window.from+13*3600};
 d.quality={available:true,window:cur,attempts:100,success:99,failed:1,anomaly:0,usage_requests:80,frt_available:true,frt_observed:99,frt_p95:{lower_ms:0,upper_ms:500},peak_usage_rpm:10,peak_attempt_rpm:12,peak_tpm:1000};
 d.baseline_quality={...d.quality,window:base};
 d.quality_note='请求质量统计至 12-07 13:00（分钟质量记录约 1 小时后核验完成），对照时段截取相同时长';
 h.context.fetch=async(url,opt)=>url.startsWith('/usage/analysis/details?')?{ok:true,status:200,json:async()=>d}:oldFetch(url,opt);
 await h.get('usageAnalysisEntry').onclick();
 const range=h.get('caQualityRange').textContent;
 assert.match(range,/统计至 12-07 13:00/);
 assert.doesNotMatch(range,/本期：|对照：/);
 assert.doesNotMatch(h.get('caQualityCards').innerHTML,/资料不齐|资料不足/);
});
