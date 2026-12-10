// Real Chrome/CDP regression against the complete repository page and local synthetic APIs.
// No live Monitor, production data, external network or input.value assignments.
// Usage: node dev/test-logchain-time-picker-browser.mjs --browser <chrome> --out <directory>
import assert from 'node:assert/strict';
import {readFileSync,writeFileSync,mkdirSync,mkdtempSync} from 'node:fs';
import {spawn} from 'node:child_process';
import {createServer} from 'node:http';
import {once} from 'node:events';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {assertSafeEvidence} from './evidence-assignments.mjs';
const root=path.resolve(path.dirname(fileURLToPath(import.meta.url)),'..');
const args=process.argv.slice(2),option=name=>args[args.indexOf(name)+1];
assert.ok(args.includes('--browser')&&args.includes('--out'),'--browser and --out required (put artifacts on a disk with free space)');
const out=path.resolve(option('--out'));mkdirSync(out,{recursive:true});
const profile=mkdtempSync(path.join(out,'profile-'));
const html=readFileSync(path.join(root,'monitor/page.html'),'utf8');
const embedSource=readFileSync(path.join(root,'monitor/server.go'),'utf8');
const embedMap=new Map([...embedSource.matchAll(/\/\/go:embed ([^\r\n]+)\r?\nvar (\w+)/g)].map(m=>[m[2],m[1]]));
const assets=new Map([...embedSource.matchAll(/r\.GET\("([^"\n]+\.(?:js|css))",[\s\S]*?c\.Data\(http\.StatusOK, "[^"]+", (?:\[\]byte\()?([\w]+)\)?\)/g)].map(m=>[m[1],embedMap.get(m[2])]));
const replayFile=process.env.LOGCHAIN_PROTOCOL_REPLAY_ROW_FILE;
let replayRow;
if(replayFile){
  const raw=readFileSync(replayFile,'utf8');
  assertSafeEvidence(raw);
  replayRow=JSON.parse(raw);
  assert.ok(Number.isSafeInteger(replayRow.id)&&replayRow.id>0,'expected a row from the synthetic Go replay');
  assert.equal(replayRow.request_id,'fixture-root');
  assert.equal(replayRow.protocol_facts?.response_status,'failed');
  assert.ok(replayRow.diagnostic_facts?.truncated&&replayRow.anomaly_tags?.includes('response_failed'));
}
const requests=[],checks=[],exceptions=[],external=[],consoleErrors=[];
let scenario='complete',taskSeq=0;
let refreshGate,refreshCount=0;
const tasks=new Map();
const replayQueries=[];
function json(res,status,data){res.writeHead(status,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(JSON.stringify(data))}
function result(task,status){return {investigation_id:task.id,status,source_status:status==='partial'
  ?[{source:'cloudfront',status:'disabled'},{source:'nginx',status:'unavailable'},{source:'newapi_database',status:'empty'}]:[],
  summary:{classification:'inconclusive',evidence_level:'unavailable',conclusion:'本地合成证据不足，不能确定责任方'},
  observability:{schema_version:'observability.v1',from:task.body.from,to:task.body.to,events:[],source_quality:[],summary:{evidence_level:'unavailable',candidate:false,conclusion:'本地合成证据不足，不能确定责任方'}}}}
const server=createServer(async(req,res)=>{
  const url=new URL(req.url,'http://127.0.0.1');
  const chunks=[];for await(const c of req)chunks.push(c);
  const text=Buffer.concat(chunks).toString();
  requests.push({method:req.method,path:url.pathname,body:text?JSON.parse(text):null,scenario});
  if(url.pathname==='/'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});res.end(html);return}
  if(assets.has(url.pathname)){
    const file=assets.get(url.pathname);assert.ok(file,'static asset mapping '+url.pathname);
    res.writeHead(200,{'Content-Type':url.pathname.endsWith('.css')?'text/css':'application/javascript'});
    res.end(readFileSync(path.join(root,'monitor',file)));return;
  }
  if(url.pathname==='/me'){json(res,200,{name:'Local browser fixture',is_root:false});return}
  if(url.pathname==='/api/brand'){json(res,200,{name:'离线交互验证'});return}
  if(url.pathname==='/data'){json(res,200,{enabled:false});return}
  if(url.pathname==='/logchain/requests'){
    const tag=url.searchParams.get('anomaly'), rows=[];
    if(scenario==='same-query'){
      const generation=++refreshCount;
      if(refreshGate)await refreshGate;
      for(let id=generation===1?34:35;id>=1;id--){
        const observed=id===17?{anomaly_tags:['response_failed'],use_time:2,completion_tokens:17,end_reason:'client_gone',protocol_facts:{response_status:'failed'},
          diagnosis:{cause_known:false,reason:'协议已失败，错误来源待查',responsibility:'待查',evidence_level:'unavailable',missing:[{field:'failure_stage',status:'source_parse_incomplete'}]}}:
          id===18?{anomaly_tags:['client_gone'],use_time:20,completion_tokens:0,end_reason:'client_gone'}:
          {anomaly_tags:['stream'],use_time:21,completion_tokens:4,end_reason:'timeout',protocol_facts:{failure_stage:'after_first_content',transport_error:'stream_idle_timeout',cancel_source:'platform'}};
        rows.push({id,request_id:'fixture-row-'+id,created_at:1794000000+id,user_id:7,channel_id:5,type:2,is_stream:true,use_time_known:true,...observed});
      }
      json(res,200,{rows,cloudwatch_enabled:true,has_more:false,scope:{}});return;
    }
    if(scenario==='query-replay'){
      replayQueries.push(tag);
      json(res,200,{rows:['err_anom','response_failed'].includes(tag)?[replayRow]:[],has_more:false,scope:{}});
      return;
    }
    if(['response_failed','response_incomplete','refusal'].includes(tag)){
      const protocol={response_failed:{response_status:'failed',terminal_event_type:'response.failed',upstream_error_recorded:true,upstream_error_code:'response_reset',upstream_error_type:'transport',upstream_error_status:502,upstream_http_status:'200',first_event_ms:0,first_content_ms:58},response_incomplete:{response_status:'incomplete'},refusal:{reject_reason:'claude_stop_reason=refusal'}};
      const at=Date.parse(url.searchParams.get('from')+'T'+url.searchParams.get('from_time')+':15+08:00')/1000;
      rows.push({id:10,created_at:at,request_id:'fixture-root',user_id:7,username:'fixture-customer',model_name:'fixture-model',group:'fixture-group',type:2,channel_id:5,is_stream:true,frt_ms:407,completion_tokens:3,cost_usd:.02,
        anomaly_tags:[tag],end_reason:'eof',protocol_facts:{...protocol[tag],root_edge_http_status:'200',stream_end_reason:'eof'}});
      const radiusReason={response_failed:'response_failed',response_incomplete:'protocol_incomplete',refusal:'model_refusal'}[tag];
      json(res,200,{rows,has_more:false,cloudwatch_enabled:false,scope:{},blast_radius:{shape:'single_channel',rows:1,page_has_more:false,shape_why:'本地合成影响面',reasons:{items:[{reason:radiusReason,count:1,customers:1,channels:1}],other_items:0,other_count:0},faults:[{fault:'unknown',count:1}]}});return;
    }
    json(res,200,{rows,has_more:false,cloudwatch_enabled:false,scope:{}});return;
  }
  if(url.pathname==='/logchain/filters'){json(res,200,{groups:[],channels:[],domains:[]});return}
  if(url.pathname==='/logchain/investigations'&&req.method==='POST'){
    if(scenario==='create-network'){req.socket.destroy();return}
    if(scenario==='create-http'){json(res,503,{error:'本地模拟：来源不可用'});return}
    const id='fixture-'+(++taskSeq),task={id,body:JSON.parse(text),scenario,polls:0,cancelled:false};tasks.set(id,task);
    if(scenario==='slow-create')await new Promise(r=>setTimeout(r,1200));
    json(res,202,{investigation_id:id,poll_after_ms:200});return;
  }
  const match=url.pathname.match(/^\/logchain\/investigations\/(fixture-\d+)(\/cancel)?$/);
  if(match){
    const task=tasks.get(match[1]);assert.ok(task,'known fixture task');
    if(match[2]){
      if(task.scenario==='cancel-race'){await new Promise(r=>setTimeout(r,1200));json(res,503,{error:'本地模拟：迟到的取消失败'});return}
      if(task.scenario==='cancel-error'&&!task.cancelAttempted){task.cancelAttempted=true;json(res,503,{error:'本地模拟：取消暂不可用'});return}
      task.cancelled=true;json(res,200,result(task,'cancelled'));return;
    }
    task.polls++;
    if(task.scenario==='poll-network'){req.socket.destroy();return}
    if(task.scenario==='poll-http'){json(res,503,{error:'本地模拟：读取任务失败'});return}
    const pending=['cancel','cancel-error','close-running'].includes(task.scenario);
    if(task.scenario==='cancel'&&task.polls===2)await new Promise(r=>setTimeout(r,1100));
    json(res,200,result(task,task.cancelled?'cancelled':task.polls===1||pending?'running':task.scenario==='cancel-race'?'complete':task.scenario));return;
  }
  // Unrelated dashboard reads are inert synthetic empty payloads; writes fail closed.
  if(req.method!=='GET'){json(res,405,{error:'fixture has no write route'});return}
  json(res,200,{});
});
server.listen(0,'127.0.0.1');await once(server,'listening');
const origin='http://127.0.0.1:'+server.address().port;
const browser=spawn(option('--browser'),['--headless=new','--remote-debugging-pipe','--no-first-run','--no-default-browser-check','--disable-background-networking','--disable-component-update','--disable-sync','--disable-default-apps','--disable-client-side-phishing-detection','--metrics-recording-only','--lang=zh-CN','--window-size=1280,950',`--user-data-dir=${profile}`,'about:blank'],{stdio:['ignore','pipe','pipe','pipe','pipe'],windowsHide:true});
let seq=0,received='',sessionId;
const pending=new Map();
browser.stderr.on('data',()=>{});
browser.stdio[4].on('data',chunk=>{
  received+=chunk.toString();
  for(let at;(at=received.indexOf('\0'))>=0;){
    const text=received.slice(0,at);received=received.slice(at+1);if(!text)continue;
    const msg=JSON.parse(text),task=pending.get(msg.id);
    if(task){pending.delete(msg.id);clearTimeout(task.timer);msg.error?task.reject(new Error(JSON.stringify(msg.error))):task.resolve(msg.result)}
    else if(msg.method==='Runtime.exceptionThrown')exceptions.push(msg.params.exceptionDetails);
    else if(msg.method==='Runtime.consoleAPICalled'&&msg.params.type==='error')consoleErrors.push(msg.params.args);
    else if(msg.method==='Fetch.requestPaused'){
      const allowed=msg.params.request.url.startsWith(origin+'/');
      if(!allowed)external.push(msg.params.request.url);
      call(allowed?'Fetch.continueRequest':'Fetch.failRequest',{requestId:msg.params.requestId,...(allowed?{}:{errorReason:'BlockedByClient'})}).catch(()=>{});
    }
  }
});
function call(method,params={},session=sessionId){return new Promise((resolve,reject)=>{
  const id=++seq,timer=setTimeout(()=>{pending.delete(id);reject(new Error('CDP timeout '+method))},10000);
  pending.set(id,{resolve,reject,timer});browser.stdio[3].write(JSON.stringify({id,method,params,...(session?{sessionId:session}:{})})+'\0');
})}
async function evaluate(expression){const r=await call('Runtime.evaluate',{expression,returnByValue:true,awaitPromise:true});if(r.exceptionDetails)throw new Error(JSON.stringify(r.exceptionDetails));return r.result.value}
const pause=ms=>new Promise(r=>setTimeout(r,ms));
async function waitFor(expression){const until=Date.now()+7000;do{if(await evaluate(expression))return;await pause(50)}while(Date.now()<until);throw new Error('waitFor '+expression)}
async function screenshot(name){
  const visible=await evaluate("document.body.innerText+'\\n'+Array.from(document.querySelectorAll('input,textarea')).filter(e=>e.getClientRects().length&&e.value).map(e=>(e.name||e.id)+'='+e.value).join('\\n')");
  assertSafeEvidence(visible);
  const r=await call('Page.captureScreenshot',{format:'png'});
  writeFileSync(path.join(out,name+'.png'),Buffer.from(r.data,'base64'));
}
async function click(selector){
  const p=await evaluate(`(()=>{const e=document.querySelector(${JSON.stringify(selector)});if(!e)throw Error('missing click target');e.scrollIntoView({block:'center',inline:'nearest'});const r=e.getBoundingClientRect(),x=r.x+r.width/2,y=r.y+r.height/2;const hit=document.elementFromPoint(x,y);return {x,y,width:r.width,height:r.height,hit:hit===e||e.contains(hit),disabled:e.matches(':disabled')};})()`);
  assert.ok(p.width&&p.height&&p.hit&&!p.disabled,'clickable '+selector+JSON.stringify(p));
  await call('Input.dispatchMouseEvent',{type:'mousePressed',x:p.x,y:p.y,button:'left',clickCount:1});
  await call('Input.dispatchMouseEvent',{type:'mouseReleased',x:p.x,y:p.y,button:'left',clickCount:1});
}
const codes={Tab:9,Enter:13,Escape:27,Home:36,End:35,ArrowUp:38,ArrowDown:40,ArrowLeft:37,ArrowRight:39,Backspace:8,a:65};
async function key(key,modifiers=0){const params={key,code:key,windowsVirtualKeyCode:codes[key]||key.toUpperCase().charCodeAt(0),modifiers};await call('Input.dispatchKeyEvent',{type:'keyDown',...params});await call('Input.dispatchKeyEvent',{type:'keyUp',...params})}
async function text(selector,value){await click(selector);await key('a',2);await call('Input.insertText',{text:value});if(selector.endsWith('.cur-year'))await key('Enter');await key('Tab')}
async function select(selector,index){await click(selector);await key('Home');for(let n=0;n<index;n++)await key('ArrowDown');await key('Enter');if(args.includes('--trace'))console.log(selector,await evaluate("({active:document.activeElement?.tagName+'#'+document.activeElement?.id,year:document.querySelector('#lcInvestigationCalendar .cur-year')?.value})"))}
async function state(){return evaluate(`({inputs:['From','To'].map(s=>{const e=document.getElementById('lcInvestigation'+s),b=document.getElementById('lcInvestigation'+s+'Pick'),r=b.getBoundingClientRect();return {value:e.value,disabled:e.matches(':disabled'),readOnly:e.readOnly,buttonDisabled:b.matches(':disabled'),buttonWidth:r.width,buttonHeight:r.height}}),panelHidden:document.getElementById('lcInvestigationPanel').hidden,dialogOpen:document.getElementById('lcInvestigationTimeDialog').open,submitDisabled:document.getElementById('lcInvestigationSubmit').disabled,result:document.getElementById('lcInvestigationResult').innerText})`)}
async function unlocked(){const s=await state();assert.ok(s.inputs.every(i=>!i.disabled&&!i.readOnly&&!i.buttonDisabled)&&!s.submitDisabled,JSON.stringify(s));return s}
async function choose(field,date,hour,minute,shot){
  await click('#lcInvestigation'+field+'Pick');await waitFor("document.getElementById('lcInvestigationTimeDialog').open");
  const [y,m,d]=date.split('-').map(Number);
  await text('#lcInvestigationCalendar .cur-year',String(y));
  if(args.includes('--trace'))console.log('year filled',await evaluate("({active:document.activeElement?.outerHTML,year:document.querySelector('#lcInvestigationCalendar .cur-year')?.value})"));
  await select('#lcInvestigationCalendar .flatpickr-monthDropdown-months',m-1);
  const selector=await evaluate(`(()=>{const a=[...document.querySelectorAll('#lcInvestigationCalendar .flatpickr-day')];const i=a.findIndex(e=>e.textContent===${JSON.stringify(String(d))}&&!e.classList.contains('prevMonthDay')&&!e.classList.contains('nextMonthDay'));if(i<0)throw Error('date missing');return '#lcInvestigationCalendar .flatpickr-day:nth-child('+(i+1)+')'})()`);
  await click(selector);
  await select('#lcInvestigationHour',hour);await select('#lcInvestigationMinute',minute);
  if(shot)await screenshot(shot);
  await click('#lcInvestigationTimeApply');
  const expected=date+'T'+String(hour).padStart(2,'0')+':'+String(minute).padStart(2,'0');
  assert.equal(await evaluate(`document.getElementById('lcInvestigation${field}').value`),expected);
  return expected;
}
async function open(){await click('#lcInvestigationOpen');await unlocked()}
async function terminal(mode){scenario=mode;await click('#lcInvestigationSubmit');await waitFor("!document.getElementById('lcInvestigationSubmit').disabled");return unlocked()}
async function check(name,fn){const start=Date.now();try{const evidence=await fn();checks.push({name,status:'pass',ms:Date.now()-start,evidence});console.log('PASS '+name)}catch(e){checks.push({name,status:'fail',error:e.stack});throw e}}
let version,failure;
const watchdog=setTimeout(()=>browser.kill(),180000);
try{
  version=await call('Browser.getVersion',{},null);
  const {targetId}=await call('Target.createTarget',{url:'about:blank'},null);({sessionId}=await call('Target.attachToTarget',{targetId,flatten:true},null));
  await call('Page.enable');await call('Runtime.enable');await call('Fetch.enable',{patterns:[{urlPattern:'http*'}]});
  await call('Emulation.setDeviceMetricsOverride',{width:1280,height:950,deviceScaleFactor:1,mobile:false});
  await call('Emulation.setTimezoneOverride',{timezoneId:'Asia/Shanghai'});
  await call('Page.navigate',{url:origin+'/#tab=logchain'});
  await waitFor("!document.getElementById('tab-logchain')?.hidden && !!document.getElementById('lcInvestigationOpen')");
  await check('protocol filters, expansion, copied facts and refresh preserve one visible attempt',async()=>{
    await call('Browser.grantPermissions',{origin,permissions:['clipboardReadWrite','clipboardSanitizedWrite']},null);
    for(const tag of ['response_failed','response_incomplete','refusal']){
      await click('[data-lc-scope="'+tag+'"]');
      const label={response_failed:'流内失败',response_incomplete:'响应未完成',refusal:'模型拒绝'}[tag];
      // All three synthetic responses use row 10. Wait for the selected response
      // before clicking so a late repaint cannot replace the mouse-down target.
      await waitFor(`document.querySelector('tr[data-lc-id="10"] .lc-tag')?.textContent===${JSON.stringify(label)}&&!document.getElementById('lcStatus').textContent.includes('加载中')`);
      const radiusText=await evaluate("document.querySelector('.lc-radius-reasons')?.textContent||''");
      assert.ok(radiusText.includes(label),`影响面原因表缺少 ${label}: ${radiusText}`);
      await click('tr[data-lc-id="10"]');
      await waitFor("!!document.querySelector('.lc-detail [data-lc-copy]')");
      const detail=await evaluate("document.querySelector('.lc-detail').innerText");
      assert.ok(detail.includes('入口 HTTP')&&detail.includes('未记录')&&detail.includes('eof'));
      if(tag==='response_failed'){
        assert.ok(detail.includes('同次尝试的上游错误')&&detail.includes('response_reset'));
        await screenshot('09-protocol-attempt');
      }
      if(tag==='response_incomplete')assert.ok(detail.includes('原因未记录'));
      if(tag==='refusal')assert.ok(detail.includes('claude_stop_reason=refusal'));
      await click('.lc-detail [data-lc-copy]');
      await waitFor("(async()=> (await navigator.clipboard.readText()).includes('本站 Request ID：fixture-root'))()");
      const copied=await evaluate("navigator.clipboard.readText()");
      assert.ok(copied.includes('上游 Request ID：未记录')&&copied.includes('根请求入口 HTTP（Nginx）：200')&&copied.includes('入口 HTTP：未记录'));
      if(tag==='response_failed'){
        for(const expected of ['上游 HTTP：200','错误对象状态：502','协议结果：failed','首字耗时（NewAPI FRT）：407 ms','首字节耗时：未记录','首个可用事件耗时：0 ms','首个可用内容耗时：58 ms']){
          assert.ok(copied.includes(expected),expected);
        }
      }
      const count=requests.filter(r=>r.path==='/logchain/requests').length;
      await evaluate("window.dispatchEvent(new Event('focus'))");
      await waitFor("!!document.querySelector('.lc-detail [data-lc-copy]')");
      assert.equal(requests.filter(r=>r.path==='/logchain/requests').length,count,'reading an expanded row pauses automatic refresh');
      await click('tr[data-lc-id="10"]');
      await evaluate("window.dispatchEvent(new Event('focus'))");
      const until=Date.now()+8000;
      while(requests.filter(r=>r.path==='/logchain/requests').length===count && Date.now()<until)await pause(80);
      assert.ok(requests.filter(r=>r.path==='/logchain/requests').length>count);
      await waitFor("!!document.querySelector('tr[data-lc-id=\"10\"]')&&!document.querySelector('.lc-detail')");
    }
  });
  if(replayRow)await check('Go query 588-byte replay retains protocol failure and incomplete attribution in list, details and clipboard',async()=>{
    scenario='query-replay';
    const rowSelector='tr[data-lc-id="'+replayRow.id+'"]';
    for(const tag of ['err_anom','response_failed']){
      await click('[data-lc-scope="'+tag+'"]');
      await waitFor(`!document.querySelector('.lc-detail')&&document.querySelector(${JSON.stringify(rowSelector)})?.textContent.includes('流内失败')`);
      assert.equal(replayQueries.at(-1),tag);
      assert.equal(await evaluate("document.querySelectorAll('#lcTableBody tr[data-lc-id]').length"),1);
      await click(rowSelector);
      await waitFor("!!document.querySelector('.lc-detail [data-lc-copy]')");
      const fields=await evaluate("Object.fromEntries(Array.from(document.querySelectorAll('.lc-detail .lc-kv'),e=>[e.querySelector('span')?.textContent,e.querySelector('b')?.textContent]))");
      assert.equal(fields['协议结果'],'failed');
      assert.equal(fields['归因证据截断'],'是');
      await evaluate("navigator.clipboard.writeText('')");
      await click('.lc-detail [data-lc-copy]');
      await waitFor("(async()=> (await navigator.clipboard.readText()).includes('协议结果：failed'))()");
      const copied=await evaluate("navigator.clipboard.readText()");
      assert.ok(copied.includes('归因证据截断：是'));
      if(tag==='response_failed')await screenshot('09-query-protocol-truncation');
    }
    scenario='complete';
    return {filters:['err_anom','response_failed'],visibleRows:1,protocol:'failed',attributionTruncated:true,clipboardVerified:true};
  });
  await check('same-condition refresh keeps the expanded source row and scroll anchor through a reordered page without a cloud query',async()=>{
    scenario='same-query';
    await click('[data-lc-scope="err_anom"]');
    await waitFor("!!document.querySelector('tr[data-lc-id=\"17\"]')");
    const row=id=>'tr[data-lc-id="'+id+'"]';
    for(const [id,checks] of [[17,['总耗时：2s','输出 tokens：17','协议结果：failed','取消来源：未记录']],[18,['总耗时：20s','输出 tokens：0','协议结果：未记录']],[19,['失败阶段：after_first_content','传输错误：stream_idle_timeout','取消来源：platform']]]){
      const visible=await evaluate(`document.querySelector(${JSON.stringify(row(id))}).innerText`);
      for(const fact of checks)assert.ok(visible.includes(fact),fact);
    }
    await click(row(17));
    let release;
    refreshGate=new Promise(resolve=>{release=resolve});
    const creates=()=>requests.filter(r=>r.method==='POST'&&r.path==='/logchain/investigations').length;
    const initial=creates(),position="document.querySelector('#lc-detail-17 [data-lc-copy]').getBoundingClientRect().top";
    try{
      await click('#lcApply');
      await waitFor("document.getElementById('lcStatus').textContent.includes('加载中')");
      await evaluate("(()=>{const copy=document.querySelector('#lc-detail-17 [data-lc-copy]');copy.scrollIntoView({block:'center'});copy.focus({preventScroll:true})})()");
      const before=await evaluate(position);
      release();
      await waitFor("!!document.querySelector('tr[data-lc-id=\"35\"]')&&!document.getElementById('lcStatus').textContent.includes('加载中')");
      const after=await evaluate(position);
      assert.ok(Math.abs(before-after)<=2,JSON.stringify({before,after}));
      assert.equal(await evaluate("document.activeElement.matches('#lc-detail-17 [data-lc-copy]')"),true);
      assert.equal(creates(),initial);
      await click('#lc-detail-17 [data-lc-copy]');
      await waitFor("(async()=> (await navigator.clipboard.readText()).includes('待补：failure_stage：命中日志尚有解析失败'))()");
      const copied=await evaluate("navigator.clipboard.readText()");
      for(const fact of ['总耗时：2s','输出 tokens：17','当条日志原因：协议已失败，错误来源待查','统一证据等级：证据不足','原因状态：原因待补证'])assert.ok(copied.includes(fact),fact);
      await screenshot('same-query-expanded');
      return {rowsBefore:34,rowsAfter:35,anchorTopBefore:before,anchorTopAfter:after,cloudCreates:creates()-initial,copySourceGapVerified:true};
    }finally{release();refreshGate=null;scenario='complete'}
  });
  await check('first open, visible time buttons, no enabled source required',async()=>{await open();await screenshot('10-first-open');const s=await state();assert.ok(s.inputs.every(i=>!i.value&&i.buttonHeight>=40));return s});
  await check('mouse selects and modifies complete start/end dates, hours and minutes',async()=>{
    await choose('From','2025-12-31',23,30);
    await choose('From','2026-10-08',23,30,'11-start-calendar');
    await choose('To','2026-10-09',1,30,'12-end-calendar');
    await choose('From','2026-10-08',23,29);await choose('From','2026-10-08',23,30);
    await text('#lcInvestigationRequestID','fixture-request-only');await screenshot('13-selected-range');return state();
  });
  await check('UTC POST, exact two-hour cross-day range, running poll and complete result',async()=>{
    scenario='complete';await click('#lcInvestigationSubmit');
    await waitFor("document.getElementById('lcInvestigationResult').innerText.includes('任务状态：查询中')");
    const loading=await state();assert.ok(loading.inputs.every(i=>i.disabled&&i.buttonDisabled));
    await waitFor("document.getElementById('lcInvestigationResult').innerText.includes('任务状态：已完成')");
    const s=await unlocked(),task=[...tasks.values()].at(-1);
    assert.equal(task.body.from,'2026-10-08T15:30:00.000Z');assert.equal(task.body.to,'2026-10-08T17:30:00.000Z');assert.equal(task.body.timezone,'Asia/Shanghai');assert.equal(task.body.schema_version,'observability.v1');assert.ok(task.polls>=2);
    assert.match(s.result,/北京时间，左闭右开/);await screenshot('14-complete');return {body:task.body,polls:task.polls,state:s};
  });
  await check('calendar cancel and Escape preserve typed values',async()=>{
    const before=(await state()).inputs[0].value;await click('#lcInvestigationFromPick');await select('#lcInvestigationHour',9);await click('#lcInvestigationTimeCancel');assert.equal((await state()).inputs[0].value,before);
    await click('#lcInvestigationFromPick');await key('Escape');assert.equal((await state()).dialogOpen,false);assert.equal((await state()).inputs[0].value,before);
  });
  await check('partial result exposes disabled and unavailable sources before details',async()=>{const s=await terminal('partial');assert.match(s.result,/cloudfront：该来源未启用/);assert.match(s.result,/nginx：数据源不可用/);assert.match(s.result,/缺少的证据不能用于排除故障/);await screenshot('15-source-unavailable');return s});
  for(const mode of ['failed','create-http','create-network','poll-http','poll-network'])await check(mode+' unlocks for another selection/query',async()=>{const s=await terminal(mode);assert.match(s.result,/失败|不可用/);await click('#lcInvestigationToPick');assert.equal((await state()).dialogOpen,true);await key('Escape');return s});
  await check('cancel request, late poll and retry after failed cancel',async()=>{
    for(const mode of ['cancel','cancel-error']){
      scenario=mode;await click('#lcInvestigationSubmit');await waitFor("document.getElementById('lcInvestigationResult').innerText.includes('任务状态：查询中')");
      if(mode==='cancel')await pause(850);
      await click('#lcInvestigationResult [data-lc-cw-cancel]');
      if(mode==='cancel-error'){
        await waitFor("document.getElementById('lcInvestigationResult').innerText.includes('取消失败')");assert.ok((await state()).submitDisabled);await click('#lcInvestigationResult [data-lc-cw-cancel]');
      }
      await waitFor("document.getElementById('lcInvestigationResult').innerText.includes('任务状态：已取消')");await unlocked();await pause(1300);assert.match((await state()).result,/任务状态：已取消/);
    }
    await screenshot('16-cancelled');return state();
  });
  await check('terminal poll followed by late cancel error keeps completed inputs editable',async()=>{
    scenario='cancel-race';await click('#lcInvestigationSubmit');
    await waitFor("document.getElementById('lcInvestigationResult').innerText.includes('任务状态：查询中')");
    await click('#lcInvestigationResult [data-lc-cw-cancel]');
    await waitFor("document.getElementById('lcInvestigationResult').innerText.includes('任务状态：已完成')");await unlocked();
    await waitFor("document.getElementById('lcInvestigationResult').innerText.includes('迟到的取消失败')");
    const s=await unlocked();assert.match(s.result,/任务状态：已完成/);await screenshot('19-cancel-after-complete');return s;
  });
  await check('close during running poll clears input and ignores late results',async()=>{
    scenario='close-running';await click('#lcInvestigationSubmit');
    await waitFor("document.getElementById('lcInvestigationResult').innerText.includes('任务状态：查询中')");
    await click('#lcInvestigationClose');await open();await pause(1000);
    const s=await unlocked();assert.equal(s.result,'');assert.ok(s.inputs.every(i=>!i.value));
    await choose('From','2026-10-08',8,0);await choose('To','2026-10-08',9,0);await text('#lcInvestigationRequestID','fixture-reopened');return s;
  });
  await check('close while creating, reopen, no stale disable or late result',async()=>{
    scenario='slow-create';await click('#lcInvestigationSubmit');await click('#lcInvestigationClose');await open();await pause(1400);
    const s=await unlocked();assert.ok(s.inputs.every(i=>!i.value));assert.equal(s.result,'');return s;
  });
  await check('keyboard edits all native date/time segments after reopening',async()=>{
    for(const field of ['From','To']){
      const p=await evaluate(`(()=>{const e=document.getElementById('lcInvestigation${field}');e.scrollIntoView({block:'center'});const r=e.getBoundingClientRect();return {x:r.x+22,y:r.y+r.height/2}})()`);
      await call('Input.dispatchMouseEvent',{type:'mousePressed',...p,button:'left',clickCount:1});await call('Input.dispatchMouseEvent',{type:'mouseReleased',...p,button:'left',clickCount:1});
      for(let n=0;n<5;n++){await key('ArrowUp');await key('Tab')}
    }
    const s=await state();assert.ok(s.inputs.every(i=>/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(i.value)));await screenshot('17-keyboard');return s;
  });
  await check('320px and 375px dark viewport: both buttons, calendar, clock and apply stay clickable',async()=>{
    const sizes=[];
    for(const width of [320,375]){
      await call('Emulation.setDeviceMetricsOverride',{width,height:740,deviceScaleFactor:1,mobile:false});
      await choose('From','2026-10-08',8,15,'18-narrow-'+width);
      await choose('To','2026-10-08',9,45);
      await click('#lcInvestigationToPick');
      const box=await evaluate(`(()=>{const e=document.getElementById('lcInvestigationTimeDialog'),r=e.getBoundingClientRect();const b=document.getElementById('lcInvestigationToPick').getBoundingClientRect();return {left:r.left,right:r.right,top:r.top,bottom:r.bottom,width:innerWidth,scrollWidth:e.scrollWidth,clientWidth:e.clientWidth,buttonLeft:b.left,buttonRight:b.right}})()`);
      assert.ok(box.left>=0&&box.right<=width&&box.scrollWidth<=box.clientWidth,JSON.stringify(box));assert.ok(box.buttonLeft>=0&&box.buttonRight<=width,JSON.stringify(box));sizes.push(box);await key('Escape');
    }
    return sizes;
  });
  await check('foreign browser timezone and DST gap preserve Beijing selection and UTC conversion',async()=>{
    await call('Emulation.setDeviceMetricsOverride',{width:1280,height:950,deviceScaleFactor:1,mobile:false});
    await call('Emulation.setTimezoneOverride',{timezoneId:'America/New_York'});
    await choose('From','2026-03-08',2,30);await choose('To','2026-03-08',3,30);await text('#lcInvestigationPath','/v1/responses');
    await terminal('complete');const task=[...tasks.values()].at(-1);assert.equal(task.body.from,'2026-03-07T18:30:00.000Z');assert.equal(task.body.to,'2026-03-07T19:30:00.000Z');return task.body;
  });
  await check('equal, reversed, >2h windows reject without POST; exactly 2h remains allowed',async()=>{
    await choose('From','2026-10-08',8,0);const count=()=>requests.filter(r=>r.method==='POST'&&r.path==='/logchain/investigations').length;
    const start=count();
    for(const [h,m] of [[8,0],[7,59],[10,1]]){await choose('To','2026-10-08',h,m);await click('#lcInvestigationSubmit');assert.match((await unlocked()).result,/时间范围必须大于 0 且不超过 2 小时/);assert.equal(count(),start)}
    await choose('To','2026-10-08',10,0);await terminal('complete');assert.equal(count(),start+1);
    await click('#lcInvestigationClose');await open();await click('#lcInvestigationSubmit');assert.match((await unlocked()).result,/填写完整/);assert.equal(count(),start+1);
  });
  assert.equal(external.length,0,'no external network attempted');assert.equal(exceptions.length,0,JSON.stringify(exceptions));
}catch(e){failure=e;try{await screenshot('99-failure')}catch{}process.exitCode=1}
finally{
  clearTimeout(watchdog);
  const report=JSON.stringify({scope:'Complete repository HTML and production JS/CSS, real headless Chrome mouse/keyboard events; all APIs synthetic on loopback; no production/8204 or live data.',browser:version?.product,profile,checks,requests,exceptions,external,consoleErrors,failure:failure?.stack},null,2);
  try {
    assertSafeEvidence(report);
    writeFileSync(path.join(out,'browser-results.json'),report);
    if(failure)console.error(failure.stack);
  }catch(e){console.error(e.message);process.exitCode=1}
  try{await call('Browser.close',{},null)}catch{browser.kill()}
  for(const p of pending.values())clearTimeout(p.timer);
  server.closeAllConnections();server.close();
}
