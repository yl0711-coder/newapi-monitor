// Run against TestTokenMeterLoopbackUIFixture with TOKEN_METER_UI_DAY=1.
// Only the browser clock changes. Both pages read their real isolated handlers.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import {createHash} from 'node:crypto';
import {browserSession} from './browser-session.mjs';

const [fixture, scratch, out, browser] = process.argv.slice(2);
const origin = fs.readFileSync(path.join(fixture,'origin'),'utf8').trim();
assert.match(origin,/^http:\/\/127\.0\.0\.1:\d+$/);
assert.notEqual(new URL(origin).port,'8204');
const clock = Number(fs.readFileSync(path.join(fixture,'day-clock'),'utf8'));
const end = clock+10, start=end-86400;
fs.mkdirSync(out,{recursive:true});
const b = await browserSession({browser,scratch,origin});
const evidence = {browser:b.version.product,clock,from:start,sqlite_bulk:220000};
const idle = "document.querySelector('#taList')?.getAttribute('aria-busy')==='false'";
const rows = "document.querySelectorAll('#taList tbody tr')";
const latest = "window.dayQueries.at(-1)";
const query = () => b.evaluate(latest);
const count = () => b.evaluate('window.dayQueries.length');
async function settled(n,ms=12000){
  await b.waitFor('window.dayQueries.length>'+n+' && '+idle,ms);
  const q=await query();assert.equal(q.http,200);return q;
}
async function change(action){
  const n=await count();await action();return settled(n);
}
async function followUsageLog(id){
  const offset=await b.evaluate('window.usageReads.length');
  await b.click('#taUsageLog');
  await b.waitFor("!document.getElementById('tab-usage-logs').hidden && !ulModal.hidden && ulModalBody.querySelector('.ul-raw pre')");
  const record=await b.evaluate(`(()=>{
    const raw=JSON.parse(ulModalBody.querySelector('.ul-raw pre').textContent);
    const visible=[...ulModalBody.querySelectorAll('.ul-kv')].find(e=>e.querySelector('span')?.textContent==='日志 ID');
    return {visible_id:visible?.querySelector('b').textContent,id:raw.id,type:raw.type,account:raw.username,model:raw.model_name,at:raw.created_at,quota:raw.quota,request_id:raw.request_id||null};
  })()`);
  assert.equal(record.visible_id,id);assert.equal(record.id,id);assert.equal(record.type,2);
  const reads=await b.evaluate('window.usageReads.slice('+offset+')');
  assert.deepEqual(reads.filter(r=>r.path==='/usage-logs/detail').map(r=>[r.http,r.query,r.id]),[[200,{source_epoch:'fixture',log_id:id},id]]);
  assert.ok(!reads.some(r=>['/usage-logs/list','/usage-logs/count','/usage-logs/stat','/logchain/requests'].includes(r.path)));
  assert.equal(await b.evaluate("document.querySelectorAll('#ulTableWrap tbody tr').length"),1);
  await b.click('#ulModalClose');
  assert.equal(await b.evaluate('ulReset.disabled'),false,'reset must be available after closing the linked detail');
  return record;
}
async function resetLinkedLog(){
  const ready="document.querySelectorAll('#ulTableWrap tbody tr').length>1 && !ulSearch.disabled && ulModal.hidden";
  const before=await b.evaluate('window.usageReads.length');
  await b.click('#ulReset');
  await b.waitFor(ready);
  const midnight=await b.evaluate('new Date(Date.now()).setHours(0,0,0,0)/1000');
  async function ordinaryPage(offset){
    const reads=await b.evaluate('window.usageReads.slice('+offset+')');
    assert.ok(!reads.some(r=>r.path==='/usage-logs/detail'));
    const lists=reads.filter(r=>r.path==='/usage-logs/list');
    assert.equal(lists.length,1);
    const [page]=lists;
    assert.equal(page.http,200);
    assert.deepEqual(page.query,{start_timestamp:String(midnight),end_timestamp:String(clock+3600),p:'1',page_size:'100',defer_total:'1'});
    assert.ok(page.ids.includes('731204')&&page.ids.includes('731203'));
    const hash=await b.evaluate('Object.fromEntries(window.monitorHashParams())');
    assert.equal(hash.tab,'usage-logs');
    assert.ok(Object.keys(hash).every(k=>['tab','startTime','endTime','pageSize'].includes(k)));
    assert.equal(await b.evaluate('ulType.selectedOptions[0].textContent'),'所有类型');
    assert.equal(await b.evaluate('ulReset.disabled'),true);
    return {hash,page};
  }
  const reset=await ordinaryPage(before);
  await b.call('Page.reload');
  await b.waitFor("performance.getEntriesByType('navigation')[0]?.type==='reload' && "+ready);
  const reloaded=await ordinaryPage(0);
  assert.deepEqual(reloaded,reset);
  return {reset,reloaded};
}
try{
  const auth=await fetch(origin+'/test-only/token-session');
  assert.equal(auth.status,204);
  const cookie=auth.headers.get('set-cookie').split(';')[0], sep=cookie.indexOf('=');
  evidence.served_sha256={};
  const digest=bytes=>createHash('sha256').update(bytes).digest('hex');
  for(const [route,file] of [['/','page.html'],['/token-anomaly.js','token_anomaly.js'],['/token-anomaly.css','token_anomaly.css'],['/customer-health.js','customer_health.js'],['/usage-logs.js','usage_logs.js']]){
    const response=await fetch(origin+route,{headers:{Cookie:cookie},redirect:'error'});
    assert.equal(response.status,200,route);
    const sum=digest(Buffer.from(await response.arrayBuffer()));
    assert.equal(sum,digest(fs.readFileSync(new URL('../monitor/'+file,import.meta.url))),file);
    evidence.served_sha256[file]=sum;
  }
  await b.call('Network.setCookies',{cookies:[{name:cookie.slice(0,sep),value:cookie.slice(sep+1),httpOnly:true,url:origin+'/'}]});
  await b.call('Page.addScriptToEvaluateOnNewDocument',{source:`
    window.dayClock=${clock};Date.now=()=>window.dayClock*1000;
    window.dayQueries=[];window.usageReads=[];
    const fetchDay=window.fetch;
    window.fetch=async(...args)=>{
      const time=performance.now(),url=new URL(args[0],location.href);
      const response=await fetchDay(...args);
      if(url.pathname==='/anomalies/token/detection/query'){
        const q=JSON.parse(args[1].body),data=await response.clone().json();
        window.dayQueries.push({q,http:response.status,ms:Math.round(performance.now()-time),
          phases:response.headers.get('Server-Timing'),counts:data.analysis?.status_counts,
          ids:data.items?.map(v=>v.request.log_id),states:data.items?.slice(0,4).map(v=>v.result.status),
          has_more:data.has_more,total:data.latest_progress?.sample_count,pending:data.latest_progress?.states?.pending,matched:data.summary?.matched_results});
      }
      if(url.pathname.startsWith('/usage-logs/')||url.pathname==='/logchain/requests'){
        const d=await response.clone().json();window.usageReads.push({path:url.pathname,query:Object.fromEntries(url.searchParams),http:response.status,id:d.data?.id,ids:d.data?.items?.map(x=>x.id_text||String(x.id))});
      }
      return response;
    };
  `});
  await b.call('Page.navigate',{url:origin+'/#tab=anomalies&view=token'});
  const first=await settled(0,20000);
  assert.equal(first.q.from,start);assert.equal(first.q.to,clock);assert.equal(first.q.status||'','');
  assert.equal(first.q.newest_first,true);assert.equal(first.ids.length,50);assert.equal(first.has_more,true);
  assert.deepEqual(first.ids.slice(0,4),[731204,731203,731202,731201]);
  assert.deepEqual(first.states,['candidate','insufficient','not_hit','pending']);
  assert.deepEqual(first.counts,{candidate:1,insufficient:1,not_hit:220001,pending:1});
  assert.ok(first.ms<4000,'four-second report budget');
  const text=await b.evaluate("document.querySelector('#taList').innerText");
  for(const s of ['客户账号','消费日志 ID','731204','731203','731202','731201','日志计价差异','待首判','证据不足','未命中'])assert.ok(text.includes(s),s);
  const acct=text.match(/客户\s+[a-f0-9]{12}/g);assert.ok(acct?.length>=4&&new Set(acct).size===1);
  const summary=()=>b.evaluate("Object.fromEntries(['taVisibleStatus','taCoverage','taCandidateCount','taMatches'].map(id=>[id,document.getElementById(id).innerText]))");
  evidence.first_summary=await summary();
  assert.equal(evidence.first_summary.taVisibleStatus,'已采 220,004 笔，待首判 1 笔');
  assert.equal(evidence.first_summary.taCandidateCount,'异常候选 1 笔');
  assert.equal(evidence.first_summary.taMatches,'当前筛选匹配 220,004 笔');
  assert.equal(await b.evaluate("document.getElementById('taCollection').open"),false);
  assert.ok(await b.evaluate("document.querySelector('#taList tbody tr').getBoundingClientRect().top<innerHeight"));
  await b.screenshot(path.join(out,'token-today.png'));
  evidence.first=first;
  const second=await change(()=>b.click('#taNext'));
  assert.equal(second.q.after_id,first.ids.at(-1));assert.equal(second.ids.length,50);
  assert.equal(new Set([...first.ids,...second.ids]).size,100);evidence.second=second;
  const candidate=await change(()=>b.click('#taCandidateOnly'));
  assert.deepEqual(candidate.ids,[731204]);assert.equal(candidate.q.status,'candidate');
  const hit=await b.evaluate("document.querySelector('#taList tbody tr').innerText");
  assert.ok(hit.includes('731204')&&hit.includes('日志计价差异'));
  await b.click('#taList tbody .ta-log-id');await b.waitFor("document.querySelector('#taDetailBody .ta-detail-verdict')!==null");
  const detail=await b.evaluate("({title:taDetailTitle.innerText,first:taDetailBody.firstElementChild.innerText,values:Object.fromEntries([...taDetailBody.querySelectorAll('dt')].map(e=>[e.textContent,e.nextElementSibling.textContent]))})");
  assert.match(detail.title,/731204/);assert.match(detail.first,/为什么被列为候选.*日志计价差异/s);
  for(const [field,n] of [['涉及消费（quota）','600,000'],['历史公式复算（quota）','120'],['直接公式差额（quota）','599,880']])assert.equal(detail.values[field],n);
  await b.screenshot(path.join(out,'token-candidate-detail.png'));
  const matched=await followUsageLog('731204');
  assert.equal(matched.quota,600000);
  const linkedReset=await resetLinkedLog();
  evidence.candidate={id:731204,rule:'日志计价差异',first_section:detail.first,actual_quota:detail.values['涉及消费（quota）'],formula_quota:detail.values['历史公式复算（quota）'],delta:detail.values['直接公式差额（quota）'],usage_log:matched};

  const compare={view:'token',token_from:end-45,token_to:end+60,token_epoch:'fixture',token_rule:'historical_price_difference'};
  const priceCandidates=await change(()=>b.evaluate('window.monitorNavigate("anomalies",'+JSON.stringify(compare)+')'));
  assert.deepEqual(priceCandidates.ids,[731204]);
  const comparison=await change(()=>b.evaluate("(()=>{const s=document.querySelector('#taStatusFilter');s.value='';s.dispatchEvent(new Event('change',{bubbles:true}))})()"));
  assert.deepEqual(comparison.ids,[3,731204]);
  const decisions=[];
  for(const [index,id,status,title] of [[0,3,'insufficient','证据不足'],[1,731204,'candidate','为什么被列为候选']]){
    const label=await b.evaluate("document.querySelectorAll('#taList .ta-decision')["+index+"].innerText");
    await b.click('[data-ta-detail="'+index+'"]');
    await b.waitFor("document.querySelector('#taDetailBody .ta-detail-verdict') && taDetailBody.innerText.includes('日志计价差异')");
    const firstSection=await b.evaluate("(()=>{const s=taDetailBody.querySelector('.ta-detail-verdict');return {status:s.dataset.status,title:s.querySelector('h4').innerText,text:s.innerText}})()");
    assert.equal(comparison.states[index],status);assert.equal(firstSection.status,status);assert.equal(firstSection.title,title);
    assert.ok(label.includes(status==='candidate'?'异常候选':'证据不足'));assert.ok(firstSection.text.includes('日志计价差异'));
    decisions.push({id,list:label,detail:firstSection});await b.click('#taDetailClose');
  }
  evidence.same_rule_comparison={range:{from:compare.token_from,to:compare.token_to},all_ids:comparison.ids,candidate_ids:priceCandidates.ids,decisions};

  const history=await change(()=>b.evaluate(`window.monitorNavigate('anomalies',{view:'token',token_from:${start},token_to:${clock},model:'model-a',token_epoch:'fixture'})`));
  assert.equal(history.q.model,'model-a');assert.equal(history.q.from,start);assert.equal(history.q.to,clock);
  const filtered=await change(()=>b.evaluate("const el=document.querySelector('#taStatusFilter');el.value='not_hit';el.dispatchEvent(new Event('change',{bubbles:true}))"));
  const historicalPage=await change(()=>b.click('#taNext'));
  const saved=await b.evaluate("Array.from("+rows+",e=>e.innerText)");
  assert.equal(saved.length,100);const n=await count();
  await b.evaluate('window.dayClock='+String(end+2));
  await b.waitFor("window.dayQueries.length>="+(n+2)+" && "+idle,43000);
  const refreshed=await query();
  assert.deepEqual(refreshed.q,historicalPage.q);
  assert.deepEqual(await b.evaluate("Array.from("+rows+",e=>e.innerText)"),saved);
  evidence.history={q:filtered.q,refresh_pages:2,rows:saved.length,unchanged:true};
  await b.evaluate('window.dayClock='+end);
  const midnightCount=await count();
  await b.click('#taReset');
  await b.waitFor("document.querySelector('#taVisibleStatus').innerText.includes('首秒')");
  assert.equal(await count(),midnightCount,'empty midnight interval must not read the preceding day or the future');
  await b.evaluate('window.dayClock='+String(end+1));
  const reset=await settled(midnightCount);
  assert.equal(reset.q.from,end);assert.equal(reset.q.to,end+1);assert.equal(reset.q.status||'','');assert.equal(reset.q.model||'','');
  assert.deepEqual(reset.ids,[731206]);evidence.midnight=reset;
  await b.evaluate('window.dayClock='+clock);
  await change(()=>b.click('#taReset'));
  const marker=await count();
  await b.evaluate('window.dayClock='+String(end-1));
  const fresh=await settled(marker,43000);
  assert.equal(fresh.ids[0],731205);assert.equal(fresh.total,first.total+1);assert.equal(fresh.q.from,start);assert.equal(fresh.q.to,end-1);
  evidence.auto_today={newest_id:fresh.ids[0],total:fresh.total,ms:fresh.ms};
  const visit=(from,to,extra={})=>change(()=>b.evaluate("window.monitorNavigate('anomalies',"+JSON.stringify({view:'token',token_from:from,token_to:to,token_epoch:'fixture',...extra})+")"));
  const historyZero=await visit(start-3600,start-3500,{token_rule:'historical_price_difference'});
  assert.equal(historyZero.matched,0);assert.equal(historyZero.total,4);assert.equal(historyZero.pending,0);
  const closed=await summary();assert.equal(closed.taVisibleStatus,'已采 4 笔，待首判 0 笔');
  assert.equal(closed.taMatches,'当前筛选匹配 0 笔');assert.match(closed.taCoverage,/已完成/);
  await b.click('#taCollection > summary');
  const task=await b.evaluate("[...document.querySelectorAll('#taFactsHealth dt')].find(x=>x.textContent==='实时读取').nextElementSibling.innerText");
  assert.match(task,/失败.*接收来源行超时/s);
  await b.click('#taCollection > summary');
  evidence.history_zero={summary:closed,task};
  await visit(end+120,end+1500);
  const late=await change(()=>b.evaluate("(()=>{const el=document.querySelector('#taStatusFilter');el.value='';el.dispatchEvent(new Event('change',{bubbles:true}))})()"));
  assert.equal(late.total,4785);assert.equal(late.pending,4785);assert.equal(late.matched,4785);
  const lateSummary=await summary();assert.equal(lateSummary.taVisibleStatus,'已采 4,785 笔，全部待首判');assert.match(lateSummary.taCoverage,/仍在补采/);
  await b.evaluate('window.scrollTo(0,0)');await b.screenshot(path.join(out,'token-collection-lag.png'));
  evidence.lag={summary:lateSummary,http:late.http,first_page:late.ids.length,ms:late.ms};
  evidence.narrow=[];
  for(const width of [390,320]){
    await b.call('Emulation.setDeviceMetricsOverride',{width,height:844,deviceScaleFactor:1,mobile:false});
    const narrow=await b.evaluate("({width:innerWidth,viewport:document.documentElement.scrollWidth,first:document.querySelector('#taList tbody tr').getBoundingClientRect().top,row:document.querySelector('#taList tbody tr').innerText})");
    assert.ok(narrow.viewport<=width && narrow.first<844,JSON.stringify(narrow));
    await b.click('[data-ta-picker="taFrom"]');await b.waitFor('taTimeDialog.open');
    await b.click('#taTimeCancel');await b.click('[data-ta-detail="0"]');await b.waitFor("taDetail.open && taDetailBody.innerText.includes('待首判')");
    await b.click('#taDetailClose');evidence.narrow.push(narrow);
  }
  await b.call('Emulation.setDeviceMetricsOverride',{width:1280,height:950,deviceScaleFactor:1,mobile:false});
  const links={candidate:matched};
  async function pick(from,to,id,status){
    await visit(from,to);
    const page=await change(()=>b.evaluate("(()=>{taStatusFilter.value='';taStatusFilter.dispatchEvent(new Event('change',{bubbles:true}))})()"));
    const index=page.ids.map(String).indexOf(id);
    assert.ok(index>=0);assert.equal(page.states[index],status);
    await b.click('[data-ta-detail="'+index+'"]');
    await b.waitFor("taDetail.open && taDetailBody.querySelector('.ta-detail-verdict')?.dataset.status==="+JSON.stringify(status));
    return followUsageLog(id);
  }
  for(const [id,status] of [['731203','insufficient'],['731202','not_hit'],['731201','pending']]){
    links[status]=await pick(end-110,end-10,id,status);
  }
  assert.equal(links.pending.request_id,null);
  const historical=start-86400, twins=[];
  for(const id of ['9007199254740992','9007199254740993']){
    twins.push(await pick(historical,historical+1,id,'not_hit'));
  }
  assert.deepEqual(twins.map(r=>[r.account,r.model,r.at,r.request_id,r.quota]),[
    ['demo-account','history-model',historical,null,100],['demo-account','history-model',historical,null,101]]);
  const failures=[];
  for(const [epoch,id,status,reason] of [['older','731204',409,'来源'],['fixture','999999',404,'清理']]){
    await b.evaluate('window.monitorNavigate("usage-logs",'+JSON.stringify({source_epoch:epoch,log_id:id})+')');
    await b.waitFor("!ulModal.hidden && ulModalBody.innerText.includes("+JSON.stringify(reason)+")");
    const read=await b.evaluate("window.usageReads.filter(r=>r.path==='/usage-logs/detail').at(-1)");
    assert.equal(read.http,status);assert.equal(read.query.log_id,id);
    failures.push({status,message:await b.evaluate('ulModalBody.innerText')});
    await b.click('#ulModalClose');
  }
  await b.evaluate('window.monitorNavigate("usage-logs",'+JSON.stringify({startTime:historical*1000,endTime:(historical+1)*1000,pageSize:10})+')');
  await b.waitFor("document.querySelectorAll('#ulTableWrap tbody tr').length===10 && !ulSearch.disabled");
  await b.input('#ulModel','history-model');await b.click('#ulSearch');
  const pages="window.usageReads.filter(r=>r.path==='/usage-logs/list'&&r.query.model_name==='history-model')";
  await b.waitFor(pages+".length===1 && !ulSearch.disabled && ulPager.innerText.includes('11')");
  const page1=await b.evaluate(pages+'[0]');
  assert.equal(page1.ids.length,10);assert.equal(page1.ids.at(-1),'9007199254740993');
  await b.click('#ulPager [data-page="2"]');
  await b.waitFor(pages+".length===2 && !ulSearch.disabled && document.querySelectorAll('#ulTableWrap tbody tr').length===1");
  const page2=await b.evaluate(pages+'[1]');
  assert.equal(page2.query.before_id,'9007199254740993');assert.deepEqual(page2.ids,['9007199254740992']);
  await b.click('#ulTableWrap [data-detail="0"]');
  assert.equal(await b.evaluate("JSON.parse(ulModalBody.querySelector('.ul-raw pre').textContent).id"),page2.ids[0]);
  assert.equal(b.exceptions.length,0);assert.equal(b.external.length,0);
  fs.writeFileSync(path.join(out,'usage-log-links.json'),JSON.stringify({browser:b.version.product,served_sha256:evidence.served_sha256,links,linkedReset,twins,failures,search_pages:[page1,page2]},null,2)+'\n');
  fs.writeFileSync(path.join(out,'token-day-ui.json'),JSON.stringify(evidence,null,2)+'\n');
  console.log(JSON.stringify({http:first.http,ms:first.ms,counts:first.counts,lookup:matched.id,history_rows:saved.length}));
}finally{await b.close()}
