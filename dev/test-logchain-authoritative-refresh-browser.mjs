// Runs the real admin page on loopback with synthetic request and task responses.
import assert from 'node:assert/strict';
import {once} from 'node:events';
import {mkdirSync,readFileSync,writeFileSync} from 'node:fs';
import {createServer} from 'node:http';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {browserSession} from './browser-session.mjs';
import {assertSafeEvidence} from './evidence-assignments.mjs';

const [chrome,out,fixture]=process.argv.slice(2);
assert.ok(chrome&&out&&fixture,'Usage: node dev/test-logchain-authoritative-refresh-browser.mjs <chrome> <evidence-dir> <review-fixture.json>');
const cases=JSON.parse(readFileSync(fixture,'utf8'));
const root=fileURLToPath(new URL('../monitor/',import.meta.url));
const read=file=>readFileSync(path.join(root,file),'utf8');
const definitions=read('server.go');
const embed=new Map([...definitions.matchAll(/\/\/go:embed ([^\r\n]+)\r?\nvar (\w+)/g)].map(m=>[m[2],m[1]]));
const assets=new Map([...definitions.matchAll(/r\.GET\("([^"\n]+\.(?:js|css))",[\s\S]*?c\.Data\(http\.StatusOK, "[^"]+", (?:\[\]byte\()?([\w]+)\)?\)/g)].map(m=>[m[1],embed.get(m[2])]));
const base={id:17,user_id:7,request_id:'fixture-root-17',diagnostic_ref:'fixture-ref-17',created_at:1794000000,type:5,channel_id:1};
const verdict=state=>({cause_known:state.cause_known,responsibility_code:state.responsibility,
  responsibility:state.cause_known?'上游':'待查',reason:state.cause_known?'旧任务确认上游':'责任待判，按当前数据补证',evidence_level:state.cause_known?'exact':'unavailable'});
const oldTask={ref:base.diagnostic_ref,diagnosis:verdict(cases.old_task),diagnostic_version:cases.old_task.diagnostic_version};
const twoLabels=[
  {...base,id:18,request_id:'fixture-root-18',diagnostic_ref:'fixture-ref-18',fault:'unknown',
    diagnosis:{cause_known:false,reason:'同次尝试记录传输超时',responsibility:'证据不足，责任待判',responsibility_code:'insufficient_evidence'},
    fault_evidence:{fault_class:'transport_timeout',responsibility:'insufficient_evidence',evidence_level:'unavailable'}},
  {...base,id:19,request_id:'fixture-root-19',diagnostic_ref:'fixture-ref-19',fault:'ours',
    diagnosis:{cause_known:true,reason:'上游并发／限流限制',responsibility:'平台侧',responsibility_code:'platform'},
    fault_evidence:{direct:true,variant:'rate_limit',fault_class:'rate_limit_capacity',responsibility:'platform',evidence_level:'exact',error_code:'user:concurrency_limited',reason:'上游并发／限流限制'}}
];
let current=cases.cases[0],gate,corrected=false,creates=0;
const server=createServer(async(req,res)=>{
  const route=new URL(req.url,'http://127.0.0.1').pathname;
  function json(data,status=200){res.writeHead(status,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(JSON.stringify(data))}
  if(route==='/'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});res.end(read('page.html'));return}
  if(assets.has(route)){
    res.writeHead(200,{'Content-Type':route.endsWith('.css')?'text/css':'application/javascript'});
    res.end(read(assets.get(route)));return;
  }
  if(route==='/logchain/requests'){
    if(gate)await gate;
    const row={...base,channel_id:corrected?current.latest_list.channel_id:base.channel_id,diagnosis:verdict(current.latest_list)};
    json({rows:[...twoLabels,row],cloudwatch_enabled:true,has_more:false,scope:{}});return;
  }
  if(route==='/logchain/investigations'&&req.method==='POST'){
    creates++;json({investigation_id:'fixture-task-17',poll_after_ms:200},202);return;
  }
  if(route==='/logchain/investigations/fixture-task-17'){
    json({investigation_id:'fixture-task-17',status:'complete',source_status:[],request_diagnoses:[oldTask]});return;
  }
  if(req.method!=='GET'){json({},405);return}
  if(route==='/me'){json({name:'Synthetic review',is_root:false});return}
  json(route==='/logchain/filters'?{groups:[],domains:[],channels:[]}:route==='/data'?{enabled:false}:{});
});

server.listen(0,'127.0.0.1');await once(server,'listening');
const origin='http://127.0.0.1:'+server.address().port,checks=[];
let b,release;
try{
  mkdirSync(out,{recursive:true});
  b=await browserSession({browser:chrome,scratch:path.join(out,'scratch'),origin});
  await b.call('Browser.grantPermissions',{origin,permissions:['clipboardReadWrite','clipboardSanitizedWrite']},null);
  const text=selector=>b.evaluate(`document.querySelector(${JSON.stringify(selector)}).innerText`);
  async function copy(id,expected){
    await b.evaluate("navigator.clipboard.writeText('fixture-before-copy')");
    await b.click('#lc-detail-'+id+' [data-lc-copy]');
    await b.waitFor(`navigator.clipboard.readText().then(t=>t.includes(${JSON.stringify(expected)}))`);
    return b.evaluate('navigator.clipboard.readText()');
  }
  for(const [index,item] of cases.cases.entries()){
    current=item;corrected=false;
    await b.call('Page.navigate',{url:origin+'/?case='+index+'#tab=logchain'});
    await b.waitFor("!!document.querySelector('tr[data-lc-id=\"17\"]')");
    await b.click('tr[data-lc-id="17"]');await b.click('[data-lc-cw="17"]');
    await b.waitFor("document.querySelector('tr[data-lc-id=\"17\"]').innerText.includes('旧任务确认上游')");
    const before=creates;
    gate=new Promise(resolve=>{release=resolve});corrected=true;
    await b.click('#lcApply');await b.waitFor("document.getElementById('lcStatus').textContent.includes('加载中')");
    const control="document.querySelector('#lc-detail-17 [data-lc-copy]')";
    const prior=await b.evaluate(`(()=>{const e=${control};e.scrollIntoView({block:'center'});e.focus({preventScroll:true});return e.getBoundingClientRect().top})()`);
    release();gate=null;
    await b.waitFor("document.querySelector('#lc-detail-17 .lc-cw-technical summary')?.textContent.includes('历史任务')");
    const next=await b.evaluate(`${control}.getBoundingClientRect().top`);
    assert.ok(await b.evaluate(`document.activeElement===${control}`));assert.ok(Math.abs(next-prior)<=2);
    const reason=verdict(item.latest_list).reason;
    for(const surface of [await text('tr[data-lc-id="17"]'),await text('#lc-detail-17 .lc-kvs'),await text('#lc-detail-17 .lc-cw-diagnosis'),await copy(17,reason)]){
      assert.ok(surface.includes(reason));assert.doesNotMatch(surface,/旧任务确认上游/);
    }
    await b.click('#lc-detail-17 .lc-cw-technical summary');
    assert.ok((await text('#lc-detail-17 .lc-cw-technical')).includes('任务当时的结论：旧任务确认上游'));
    assert.equal(creates-before,0);
    if(index===0){
      assertSafeEvidence(await text('body'));
      await b.screenshot(path.join(out,'current-row-and-task-history.png'));
    }
    checks.push({name:item.name,channel:item.latest_list.channel_id,rowAndDetailCurrent:true,copyCurrent:true,
      historyAccessible:true,focusRetained:true,anchorDeltaPx:next-prior,cloudPostsOnRefresh:creates-before});
  }
  for(const [id,required,forbidden] of [[18,['传输超时','责任待判'],/上游响应超时/],[19,['限流或容量','平台限流'],/上游限流|上游并发／限流限制/]]){
    await b.click('tr[data-lc-id="'+id+'"]');
    for(const surface of [await text('tr[data-lc-id="'+id+'"]'),await text('#lc-detail-'+id+' .lc-kvs'),await copy(id,required[0])]){
      for(const term of required)assert.ok(surface.includes(term),term);
      assert.doesNotMatch(surface,forbidden);
    }
    checks.push({name:id===18?'timeout without owner':'platform account rate limit',listDetailAndCopy:true});
  }
  assert.equal(b.exceptions.length,0);assert.equal(b.external.length,0);
  const report=JSON.stringify({source:'Synthetic loopback API and repository page',browser:b.version.product,checks,exceptions:0,external:0},null,2);
  assertSafeEvidence(report);writeFileSync(path.join(out,'browser-results.json'),report);console.log(report);
}finally{
  release?.();if(b)await b.close();
  server.closeAllConnections();server.close();
}
