// Real Chrome clicks and keyboard against repository assets and loopback-only fixtures.
// Usage: node dev/test-token-anomaly-browser.mjs --browser <chrome> --out <D-drive directory>
import assert from 'node:assert/strict';
import {readFileSync,writeFileSync,mkdirSync,mkdtempSync,readdirSync,rmSync} from 'node:fs';
import {spawn} from 'node:child_process';
import {createHash} from 'node:crypto';
import {createServer} from 'node:http';
import {once} from 'node:events';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {epoch,at,access,health,detectionHealth,notifyHealth,report,detail,receipt,progressFixture,progressHealth} from './token-anomaly-fixture.mjs';
const root=path.resolve(path.dirname(fileURLToPath(import.meta.url)),'..');
const args=process.argv.slice(2),option=name=>args[args.indexOf(name)+1];
const phase2Detail=args.includes('--phase2-detail')?JSON.parse(readFileSync(option('--phase2-detail'),'utf8')):null;
assert.ok(args.includes('--browser')&&args.includes('--out'));
const out=path.resolve(option('--out'));mkdirSync(out,{recursive:true});
const scratch=path.resolve(args.includes('--scratch')?option('--scratch'):out);mkdirSync(scratch,{recursive:true});
const profile=mkdtempSync(path.join(scratch,'profile-')),browserTemp=mkdtempSync(path.join(scratch,'temp-')),downloads=mkdtempSync(path.join(scratch,'downloads-'));
const html=readFileSync(path.join(root,'monitor/page.html'),'utf8'),embedSource=['server.go','customer_analysis_views.go'].map(file=>readFileSync(path.join(root,'monitor',file),'utf8')).join('\n');
const embedMap=new Map([...embedSource.matchAll(/\/\/go:embed ([^\r\n]+)\r?\nvar (\w+)/g)].map(m=>[m[2],m[1]]));
embedMap.set('customerAnalysisBundle',[embedMap.get('customerAnalysisPanelsJS'),embedMap.get('customerAnalysisJS')]);
const assets=new Map([...embedSource.matchAll(/r\.GET\("([^"\n]+\.(?:js|css))",[\s\S]*?c\.Data\(http\.StatusOK, "[^"]+", (?:\[\]byte\()?([\w]+)\)?\)/g)].map(m=>[m[1],embedMap.get(m[2])]));
// Theme assets use the shared static route table in RegisterRoutes.
for(const m of embedSource.matchAll(/"([^"\n]+\.(?:js|css))":\s*\{(\w+),\s*"(?:text\/css|application\/javascript); charset=utf-8"\}/g)){
 const file=embedMap.get(m[2]);assert.ok(file,'missing embed for '+m[1]);assets.set(m[1],file);
}
// Mirror registerWorkbenches' shared embed.FS routes. A reference must be
// both embedded and served by the production registration loop.
const wb=readFileSync(path.join(root,'monitor/workbench_integration.go'),'utf8');
const embedded=new Set(wb.match(/\/\/go:embed ([^\r\n]+)\r?\nvar wbAssets embed\.FS/)?.[1].split(/\s+/));
const routes=wb.match(/for _, path := range \[\]string\{([^}]+)\} \{[\s\S]*?wbAssets\.ReadFile\(path\)[\s\S]*?r\.GET\("\/"\+path,/);
assert.ok(routes,'missing workbench registration');
for(const file of JSON.parse('['+routes[1]+']')){
 assert.ok(embedded.has(file)&&/^[a-z_]+\.(?:css|js)$/.test(file),'missing workbench embed for '+file);
 assets.set('/'+file,file);
}
for(const match of html.matchAll(/(?:href|src)="(\/[^"?]+\.(?:css|js))(?:\?[^"]*)?"/g)){
 assert.ok(assets.get(match[1]),'page asset is absent from the fixture: '+match[1]);
}
const requests=[],checks=[],exceptions=[],external=[],consoleErrors=[];
const sha256=data=>createHash('sha256').update(data).digest('hex');
const servedAssets={'page.html':sha256(html)};
const slowFirst=args.includes('--slow-first');
let scenario=slowFirst?'slow-first':'complete';
let releaseReport,releaseHealth;
const firstReport=new Promise(r=>{releaseReport=r}),firstHealth=new Promise(r=>{releaseHealth=r});
let progressStage='initial';
let autoGeneration=0;
const localAssessment={state:'local_metering_difference',evidence_level:'exact',local_difference_confirmed:true,upstream_overcharge_confirmed:false,upstream_reason:'upstream_billing_evidence_missing',missing_fields:[],request_length_bytes:'1000',request_length_meaning:'whole_http_request_not_body_or_token_count',input_tokens:'10000',output_tokens:'2',model:'fixture-model',request_path:'/v1/messages',normal_quota_from:'9007199254740992',normal_quota_to:'9007199254740992',actual_quota:'9007199254740993',formula_difference_quota:'1',reference_input_upper:null,reference_input_difference:null};
let diagnosisStatus='pending_delivery',diagnosisTask=0;
const json=(res,status,v)=>{res.writeHead(status,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(JSON.stringify(v))};
const server=createServer(async(req,res)=>{
 const url=new URL(req.url,'http://127.0.0.1'),mode=scenario;
 let raw='';for await(const chunk of req)raw+=chunk;let body={};try{if(raw)body=JSON.parse(raw)}catch{json(res,400,{});return}
 requests.push({method:req.method,path:url.pathname,query:url.search,body,mode});
 if(url.pathname==='/'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});res.end(html);return}
 if(assets.has(url.pathname)){
  const file=assets.get(url.pathname),read=name=>readFileSync(path.join(root,'monitor',name));
  const bytes=Array.isArray(file)?Buffer.concat([read(file[0]),Buffer.from('\n'),read(file[1])]):read(file);
  servedAssets[Array.isArray(file)?url.pathname:file]=sha256(bytes);
  res.writeHead(200,{'Content-Type':url.pathname.endsWith('.css')?'text/css':'application/javascript'});res.end(bytes);return;
 }
 if(url.pathname==='/me'){json(res,200,{name:'Local synthetic browser',is_root:true});return}
 if(url.pathname==='/api/brand'){json(res,200,{name:'Local synthetic review'});return}
 if(url.pathname==='/usage-logs/detail'){
  const id=url.searchParams.get('log_id');
  if(url.searchParams.get('source_epoch')!==epoch||id!=='10'){json(res,404,{success:false,message:'未找到消费日志'});return}
  json(res,200,{success:true,data:{id,source_epoch:epoch,type:2,created_at:at,model_name:'fixture-model',quota:120}});return
 }
 if(url.pathname==='/usage-logs/meta'){json(res,200,{success:true,data:{quota_per_unit:500000,groups:[]}});return}
 if(url.pathname==='/usage-logs/shortcuts'){json(res,200,{success:true,data:[]});return}
 if(url.pathname==='/data'){json(res,200,{enabled:false});return}
 const p=url.pathname.replace('/anomalies/token/','');
 if(mode==='slow-first'){
  if(p==='detection/query')await firstReport;
  if(p==='health'||p==='detection/health'){await firstHealth;json(res,503,{available:false});return}
 }
 if(p==='detection/query'){
  if(mode==='progress'){json(res,200,progressFixture(body,progressStage));return}
  if(mode==='slow')await new Promise(r=>setTimeout(r,700));
  if(mode==='error'){json(res,503,{error:'synthetic local query unavailable'});return}
  const r=report(body,mode==='slow'?'stale-response':'fixture-model');
  if(mode==='refresh'){
   if(!body.after_id)autoGeneration++;
   r.generated_at+=autoGeneration*60;r.source_complete_through+=autoGeneration*60;
  }
  if(mode==='assessment')for(const item of r.items){item.display.assessment=localAssessment;item.result.source_complete=true}
  if(mode==='slow')for(const item of r.items)item.display.customer_name='stale-response';
  if(mode==='empty'){r.items=[];r.has_more=false;r.summary.candidate_requests=0;r.summary.observed_results=0;r.analysis.status_counts.candidate=0}
  json(res,200,r);return
 }
 if(p==='health'){json(res,200,mode==='progress'?progressHealth(progressStage):mode==='refresh'?{...health,state:{...health.state,scan_through:health.state.scan_through+autoGeneration*60}}:health);return}
 if(p==='detection/health'){
  if(mode==='progress'){
   const q=progressFixture({},progressStage).summary;
   json(res,200,{...detectionHealth,enabled:true,awaiting_first_assessment:q.unprocessed_requests,awaiting_reassessment:q.update_pending_requests,pending_reference_changes:0,
    timing:{observed_at:at,first_assess_rows:2,first_assess_us:16000,write_us:5000,assess_batch_us:25000}});
  }else json(res,200,detectionHealth);
  return
 }
 if(p==='notifications/health'){json(res,200,notifyHealth);return}
 if(p==='access'){json(res,200,mode==='disabled'?{...access,export_enabled:false}:access);return}
 if(p==='detection/detail'){const d=phase2Detail||detail(body.revision);if(mode==='assessment'){d.assessment=localAssessment;d.evidence.result.source_complete=true;d.evidence.input.usage.fields.completion_tokens={state:'valid',value:'2'}}json(res,200,d);return}
 if(p==='exports'){
  assert.equal(body.source_epoch,epoch);
  assert.equal(req.headers['x-monitor-token-csrf'],access.csrf_token);
  if(mode==='slow-export')await new Promise(r=>setTimeout(r,600));
  json(res,200,{...receipt,expires_at:Math.floor(Date.now()/1000)+3600});return
 }
 if(p.endsWith('/download')){
  assert.equal(req.headers['x-monitor-token-csrf'],access.csrf_token);
  res.writeHead(200,{'Content-Type':'application/zip','Cache-Control':'no-store'});
  const b=Buffer.alloc(22);b.write('PK\x05\x06');res.end(b);return
 }
 if(url.pathname==='/model-statistics/report'){
  json(res,200,{window:'24h',from_ts:at-86400,to_ts:at,generated_at:at,source:{facts_complete:false,note:'synthetic history gap'},models:[]});return
 }
 if(url.pathname==='/logchain/filters'){json(res,200,{groups:[],models:[],channels:[]});return}
 if(url.pathname==='/logchain/requests'){
  json(res,200,{rows:[{id:10,created_at:at+10,type:5,request_id:'fixture-request',user_id:2,username:'fixture-customer',channel_id:3,channel_name:'fixture-channel',model_name:'fixture-model',content:'fixture rejection'}],has_more:false,generated_at:at+120,query_through_ts:at+60,coverage_complete:true,cloudwatch_enabled:true});return;
 }
 if(url.pathname==='/logchain/investigations'){diagnosisTask++;diagnosisStatus='pending_delivery';json(res,200,{investigation_id:'fixture-task-'+diagnosisTask,poll_after_ms:800});return}
 if(url.pathname.startsWith('/logchain/investigations/')){if(url.pathname.endsWith('/cancel'))diagnosisStatus='cancelled';json(res,200,{status:diagnosisStatus,source_status:[],summary:{conclusion:'fixture evidence retained'}});return}
 if(/\.(css|js)$/.test(url.pathname)){res.writeHead(404);res.end();return}
 json(res,200,{});
});
server.listen(0,'127.0.0.1');await once(server,'listening');const origin='http://127.0.0.1:'+server.address().port;
const browser=spawn(option('--browser'),['--headless=new','--remote-debugging-pipe','--no-first-run','--no-default-browser-check','--disable-background-networking','--disable-component-update','--disable-sync','--disable-default-apps','--disable-client-side-phishing-detection','--metrics-recording-only','--lang=zh-CN','--window-size=1280,950',`--user-data-dir=${profile}`,'about:blank'],{stdio:['ignore','pipe','pipe','pipe','pipe'],windowsHide:true,env:{...process.env,TEMP:browserTemp,TMP:browserTemp}});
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
async function waitFor(expression,timeout=7000){const until=Date.now()+timeout;do{if(await evaluate(expression))return;await pause(50)}while(Date.now()<until);throw new Error('waitFor '+expression)}
async function screenshot(name){const r=await call('Page.captureScreenshot',{format:'png'});writeFileSync(path.join(out,name+'.png'),Buffer.from(r.data,'base64'))}
async function click(selector){
  for(let i=0;i<6;i++){
    const closed=await evaluate(`(()=>{const e=document.querySelector(${JSON.stringify(selector)});let p=e?.tagName==='SUMMARY'?e.parentElement?.parentElement:e?.parentElement,a=[];while(p){if(p.tagName==='DETAILS'&&!p.open)a.push(p);p=p.parentElement}if(!a.length)return null;const s=a.at(-1).querySelector('summary');s.scrollIntoView({block:'center'});const r=s.getBoundingClientRect();return{x:r.x+r.width/2,y:r.y+r.height/2}})()`);
    if(!closed)break;
    for(const type of ['mousePressed','mouseReleased'])await call('Input.dispatchMouseEvent',{type,...closed,button:'left',clickCount:1});
  }
  const p=await evaluate(`(()=>{const e=document.querySelector(${JSON.stringify(selector)});if(!e)throw Error('missing click target');e.scrollIntoView({block:'center',inline:'nearest'});const r=e.getBoundingClientRect(),x=r.x+r.width/2,y=r.y+r.height/2;const hit=document.elementFromPoint(x,y);return {x,y,width:r.width,height:r.height,hit:hit===e||e.contains(hit),disabled:e.matches(':disabled')};})()`);
  assert.ok(p.width&&p.height&&p.hit&&!p.disabled,'clickable '+selector+JSON.stringify(p));
  await call('Input.dispatchMouseEvent',{type:'mousePressed',x:p.x,y:p.y,button:'left',clickCount:1});
  await call('Input.dispatchMouseEvent',{type:'mouseReleased',x:p.x,y:p.y,button:'left',clickCount:1});
}
const codes={Tab:9,Enter:13,Escape:27,Home:36,End:35,ArrowUp:38,ArrowDown:40,ArrowLeft:37,ArrowRight:39,Backspace:8,a:65};
async function key(key,modifiers=0){const params={key,code:key,windowsVirtualKeyCode:codes[key]||key.toUpperCase().charCodeAt(0),modifiers};await call('Input.dispatchKeyEvent',{type:'keyDown',...params});await call('Input.dispatchKeyEvent',{type:'keyUp',...params})}
async function text(selector,value){await click(selector);await key('a',2);await call('Input.insertText',{text:value});if(selector.endsWith('.cur-year'))await key('Enter');await key('Tab')}
async function select(selector,index){await click(selector);await key('Home');for(let n=0;n<index;n++)await key('ArrowDown');await key('Enter');if(args.includes('--trace'))console.log(selector,await evaluate("({active:document.activeElement?.tagName+'#'+document.activeElement?.id,year:document.querySelector('#lcInvestigationCalendar .cur-year')?.value})"))}

async function check(name,fn,timeControls=false){
 const excluded=phase2Detail&&!name.startsWith('phase two')
  ||args.includes('--progress-only')&&!name.startsWith('first assessment')
  ||args.includes('--time-controls-only')&&!timeControls
  ||args.includes('--tasks-only')&&!/diagnosis|prefill|pending_delivery|active task/.test(name)
  ||args.includes('--token-only')&&/pending_delivery|active task/.test(name)
  ||args.includes('--evidence-only')&&!/local formula confirmation/.test(name);
 if(excluded){checks.push({name,status:'not_tested',reason:'selected scope'});return}
 const start=Date.now();
 try{const evidence=await fn();checks.push({name,status:'pass',ms:Date.now()-start,evidence});console.log('PASS '+name)}
 catch(e){checks.push({name,status:'fail',error:e.stack});throw e}
}
const rangeInputs = "['taFromDate','taFromTime','taToDate','taToTime'].map(id=>document.getElementById(id).value)";
const queryBodies = () => requests.filter(r=>r.path==='/anomalies/token/detection/query').map(r=>r.body);
async function completeQuery(action) {
 const before=queryBodies().length;await action();
 const until=Date.now()+5000;
 while(queryBodies().length===before&&Date.now()<until)await pause(50);
 assert.ok(queryBodies().length>before,'expected a report request');
 await waitFor("document.getElementById('taList').getAttribute('aria-busy')==='false'");
 return queryBodies().at(-1);
}
async function chooseMinute(field,day,hour,minute,finish='apply') {
 await click('[data-ta-picker="ta'+field+'"]');await waitFor("document.getElementById('taTimeDialog').open");
 const selector=await evaluate(`(()=>{const days=[...document.querySelectorAll('#taCalendar .flatpickr-day')];const i=days.findIndex(e=>e.textContent===${JSON.stringify(String(day))}&&!e.classList.contains('prevMonthDay')&&!e.classList.contains('nextMonthDay'));if(i<0)throw Error('date not in current month');return '#taCalendar .flatpickr-day:nth-child('+(i+1)+')'})()`);
 await click(selector);await select('#taHour',hour);await select('#taMinute',minute);
 if(finish==='escape')await key('Escape');
 else await click(finish==='cancel'?'#taTimeCancel':'#taTimeApply');
 await waitFor("!document.getElementById('taTimeDialog').open");
}
let version,failure;
const watchdog=setTimeout(()=>browser.kill(),420000);
try {
 version=await call('Browser.getVersion',{},null);
 await call('Browser.setDownloadBehavior',{behavior:'allow',downloadPath:downloads},null);
 const {targetId}=await call('Target.createTarget',{url:'about:blank'},null);({sessionId}=await call('Target.attachToTarget',{targetId,flatten:true},null));
 await call('Page.enable');await call('Runtime.enable');await call('Fetch.enable',{patterns:[{urlPattern:'http*'}]});
 await call('Emulation.setDeviceMetricsOverride',{width:1280,height:950,deviceScaleFactor:1,mobile:false});
 await call('Emulation.setTimezoneOverride',{timezoneId:'America/New_York'});
 await call('Page.addScriptToEvaluateOnNewDocument',{source:"{const NativeDate=Date,start=NativeDate.now(),now=()=>1792138980000+NativeDate.now()-start;window.Date=class extends NativeDate{constructor(...a){super(...(a.length?a:[now()]))}static now(){return now()}}}"});
 await call('Page.navigate',{url:origin+'/#tab=anomalies'});
 if(slowFirst)await check('slow first report survives a real refresh interval, missing health and access changes',async()=>{
  await waitFor("document.getElementById('taList')?.getAttribute('aria-busy')==='true'");
  const started=Date.now();await pause(31000);
  assert.equal(queryBodies().length,1);
  for(const p of ['health','detection/health'])assert.ok(requests.some(r=>r.path==='/anomalies/token/'+p));
  releaseReport();
  await waitFor("document.querySelector('[data-ta-detail]') && document.getElementById('taCoverage').innerText.includes('覆盖未知')");
  assert.equal(queryBodies().length,1);
  const elapsed=Date.now()-started;
  await screenshot('00-slow-health');
  releaseHealth();await pause(250);
  assert.ok(await evaluate("document.getElementById('taCoverage').innerText.includes('覆盖未知') && !!document.querySelector('[data-ta-detail]')"));
  scenario='disabled';await completeQuery(()=>click('#taRefresh'));
  await waitFor("document.getElementById('taExportNote').textContent.includes('导出开关关闭')");
  scenario='complete';await completeQuery(()=>click('#taRefresh'));
  await waitFor("document.getElementById('taExportNote').textContent.includes('仅生成本地脱敏包') && !document.getElementById('taCoverage').innerText.includes('健康信息未取得')");
  return {firstReportMs:elapsed,firstRequests:1,healthStatus:503,accessRestored:true};
 });
 await waitFor("document.querySelector('[data-ta-detail]')!==null");
 if(args.includes('--progress-only'))await check('first assessment, retained outcomes and collector failures in one window',async()=>{
  scenario='progress';
  const stages=[],counts=()=>evaluate("Object.fromEntries([...document.querySelectorAll('#taSummary [data-ta-status]')].map(e=>[e.dataset.taStatus,Number(e.querySelector('b').innerText)]))");
  const rows=()=>evaluate("[...document.querySelectorAll('#taList tbody tr')].map(r=>({id:Number(r.querySelector('.ta-log-id').textContent),decision:r.querySelector('.ta-result').textContent.trim()}))");
  const choose=status=>completeQuery(()=>click('#taSummary [data-ta-status="'+status+'"]'));
  const window=await completeQuery(()=>click('[data-ta-fixed]'));
  await click('#tokenAnomalyView details:has(> #taSummary) > summary');
  assert.deepEqual(await counts(),{candidate:0,insufficient:0,not_hit:0,pending:4,'':4});
  assert.equal(window.status,'');
  assert.deepEqual((await rows()).map(r=>r.id),[104,103,102,101]);
  const first=await choose('pending');
  assert.equal(first.status,'pending');assert.equal(first.from,window.from);assert.equal(first.to,window.to);
  const firstRows=await rows();assert.deepEqual(firstRows.map(r=>r.id),[104,103,102,101]);assert.ok(firstRows.every(r=>r.decision==='待首判'));
  stages.push({stage:'all_pending',counts:await counts(),rows:firstRows});
  progressStage='mixed';
  await completeQuery(()=>click('#taRefresh'));
  const mixedCounts=await counts();
  assert.deepEqual(mixedCounts,{candidate:1,insufficient:1,not_hit:1,pending:1,'':4});
  assert.match(await evaluate("document.getElementById('taSummary').innerText"),/1 笔待更新/);
  assert.match(await evaluate("document.getElementById('taSummary').innerText"),/可分析 2 条，命中 1 条/);
  const byStatus={};
  for(const [status,id,label] of [['pending',104,/待首判/],['insufficient',102,/证据不足/],['not_hit',103,/未命中/],['candidate',101,/待更新/]]){
   const q=await choose(status);assert.equal(q.status,status);
   assert.equal(q.from,window.from);assert.equal(q.to,window.to);
   assert.equal(await evaluate("document.getElementById('taStatusFilter').value"),status);
   const matches=await rows();assert.deepEqual(matches.map(r=>r.id),[id]);assert.match(matches[0].decision,label);byStatus[status]=matches[0];
  }
  await choose('');assert.deepEqual((await rows()).map(r=>r.id),[104,103,102,101]);
  stages.push({stage:'partially_assessed',counts:mixedCounts,byStatus});
  await click('.ta-progress > summary');
  const coverage=await evaluate("document.getElementById('taCoverage').innerText");
  assert.match(coverage,/采集已齐，等待首判/);assert.doesNotMatch(coverage,/超时|失败/);
  const cursors=await evaluate("document.getElementById('taUpdated').innerText");
  assert.match(cursors,/实时读取游标 .*16:19:30/);assert.match(cursors,/历史修补游标 .*15:51:40/);
  await waitFor("document.querySelector('#taFactsHealth').closest('details').open && document.querySelector('#taFactsHealth dt').innerText==='实时读取'");
  const taskRows=await evaluate("[...document.querySelectorAll('#taFactsHealth dt')].map(e=>[e.innerText,e.nextElementSibling.innerText])");
  assert.deepEqual(taskRows.map(row=>row[0]),['实时读取','延迟封口','历史修补']);
  assert.match(taskRows[0][1],/^失败 · 接收来源行超时/);assert.match(taskRows[0][1],/等待读取槽 3 ms/);assert.match(taskRows[0][1],/来源读取合计 997 ms/);assert.match(taskRows[0][1],/执行 SQL 26 ms/);assert.match(taskRows[0][1],/收行 970 ms/);
  assert.match(taskRows[0][1],/已读至 .*16:19:30/);
  assert.match(taskRows[1][1],/^成功/);assert.match(taskRows[1][1],/连续完整至/);assert.match(taskRows[1][1],/等待读取槽超时/);
  assert.match(taskRows[2][1],/^成功/);
  assert.match(taskRows[2][1],/修补游标 [^·\n]+15:51:40/);
  assert.match(taskRows[2][1],/当前窗口 [^\n]+15:50:00 至 [^\n]+15:55:00，已读至 [^\n]+15:51:40/);
  const source=await evaluate("document.getElementById('taFactsHealth').innerText"),detection=await evaluate("document.getElementById('taDetectionHealth').innerText");
  assert.match(source,/入口证据模式关闭（MONITOR_NGINX_EVIDENCE_MODE=off）/);
  assert.match(detection,/待首判 1，待更新 1/);assert.match(detection,/本批首判合计 16 ms/);assert.match(detection,/其中首判 2 笔/);
  progressStage='done';await completeQuery(()=>click('#taRefresh'));
  assert.deepEqual(await counts(),{candidate:1,insufficient:1,not_hit:2,pending:0,'':4});
  assert.equal((await rows()).length,4);assert.ok((await rows()).every(r=>!r.decision.includes('待更新')));
  stages.push({stage:'all_assessed',counts:await counts(),rows:await rows()});
  const recovered=await evaluate("document.getElementById('taCoverage').innerText");
  assert.match(recovered,/采集及首判已完成/);
  const liveTask=await evaluate("document.querySelector('#taFactsHealth dt').nextElementSibling.innerText");
  assert.match(liveTask,/^成功/);assert.match(liveTask,/最近失败.*接收来源行超时/);
  const unavailable=await evaluate("document.getElementById('taFactsHealth').innerText");
  assert.match(unavailable,/已配置入口证据，但本地证据库未打开/);
  assert.match(await evaluate("document.getElementById('taDetectionHealth').innerText"),/待首判 0，待更新 0/);
  return {window:[window.from,window.to],stages,coverage,cursors,taskRows,entry_mode:'off',detection,recovered,second_entry_source:'entry_store_unavailable'};
 });
 if(phase2Detail)await check('phase two fixed Eval and separate per-request receipts',async()=>{
  await click('[data-ta-detail]');
  await waitFor("document.querySelector('#taDetailBody details summary')!==null");
  const index=await evaluate("[...document.querySelectorAll('#taDetailBody details')].findIndex(x=>x.querySelector('summary')?.textContent.includes('opus-b-60'))");
  assert.ok(index>=0);
  const selector='#taDetailBody details:nth-of-type('+(index+1)+')';
  await click(selector+' summary');
  const rendered=await evaluate("document.querySelector('#taDetailBody').innerText");
  for(const s of ['11,694','171,512','2,473','最终普通输入 / 缓存读 / 缓存写','0.001234567890123456 USD','9,007,199,254,740,993 Token','600,000','599,880','条件估算区间'])assert.ok(rendered.includes(s),s);
  return {case:'opus-b-60',initial:11694,final:171512,output:2473,site_quota:600000,estimate:null,supplier_USD:'0.001234567890123456',official_tokens:'9007199254740993'};
 });
 await check('independent Token page, disabled sources, candidates and precision',async()=>{
  const content=await evaluate("document.getElementById('tokenAnomalyView').innerText");
  assert.match(content,/异常候选/);assert.match(content,/客户账号/);assert.match(content,/消费日志 ID/);
  assert.match(content,/判定结果/);assert.equal(await evaluate("document.querySelector('#taList .ta-log-id').textContent"),'10');
  assert.equal(await evaluate("document.querySelector('#taList .ta-decision').dataset.status"),'candidate');
  assert.match(await evaluate("document.getElementById('taCoverage').textContent"),/采集未启用/);
  assert.equal(await evaluate("document.querySelector('#taList').closest('details')===null"),true);
  assert.equal(await evaluate("[...document.querySelectorAll('details.ta-panel')].every(e=>!e.open)"),true);
  await screenshot('01-token');
 });
 await check('time presets and Beijing minute boundaries, cancellation and cross-midnight submission',async()=>{
  const layout=await evaluate("({types:['taFromDate','taFromTime','taToDate','taToTime'].map(id=>document.getElementById(id).type),controls:[...document.querySelectorAll('#taPresets button,#taFilters button[type=submit]')].map(e=>({label:e.textContent.trim(),visible:e.getBoundingClientRect().width>0&&!e.closest('details')})),hint:document.getElementById('taTimeHint').textContent})");
  assert.deepEqual(layout.types,['date','time','date','time']);assert.equal(layout.controls.length,6);assert.ok(layout.controls.every(e=>e.visible));assert.match(layout.hint,/不含结束/);
  const presets=[];
  const today=await completeQuery(()=>click('[data-ta-today]'));
  assert.equal(today.from,Date.parse('2026-10-16T00:00:00+08:00')/1000);assert.equal(today.newest_first,true);
  for(const [value,seconds] of [[1,86400],[3,259200],[7,604800]]){
   const selector='[data-ta-window="'+value+'"]';
   const q=await completeQuery(()=>click(selector));
   assert.equal(q.to-q.from,seconds);assert.equal(q.newest_first,true);presets.push({seconds});
   assert.equal(await evaluate('document.querySelector('+JSON.stringify(selector)+').getAttribute("aria-pressed")'),'true');
  }
  const fixed=await completeQuery(()=>click('[data-ta-fixed]'));assert.equal(fixed.newest_first,true);
  const before=await evaluate(rangeInputs),initialCount=queryBodies().length;
  await chooseMinute('From',14,15,20,'cancel');assert.deepEqual(await evaluate(rangeInputs),before);
  await chooseMinute('To',15,11,45,'escape');assert.deepEqual(await evaluate(rangeInputs),before);
  assert.equal(queryBodies().length,initialCount);
  await chooseMinute('From',8,23,58);await chooseMinute('To',15,23,59);
  assert.equal(queryBodies().length,initialCount,'picker edits wait for explicit query');
  await click('#taFilters button[type="submit"]');await waitFor("!document.getElementById('taError').hidden");
  assert.equal(queryBodies().length,initialCount,'7d + 1 minute blocked');
  await chooseMinute('To',15,23,58);
  const limit=await completeQuery(()=>click('#taFilters button[type="submit"]'));assert.equal(limit.to-limit.from,604800);
  await chooseMinute('From',15,23,58);await chooseMinute('To',16,16,21);
  await text('#taModel','fixture-model');
  const q=await completeQuery(()=>click('#taFilters button[type="submit"]')),values=await evaluate(rangeInputs);
  assert.deepEqual(values,['2026-10-15','23:58','2026-10-16','16:21']);
  assert.equal(q.from,Date.parse('2026-10-15T23:58:00+08:00')/1000);assert.equal(q.to,Date.parse('2026-10-16T16:21:00+08:00')/1000);
  assert.equal(q.newest_first,true);assert.equal(q.model,'fixture-model');
  await evaluate("document.getElementById('taPresets').scrollIntoView({block:'start'})");await screenshot('00-time-controls');
  await click('[data-ta-picker="taFrom"]');await screenshot('00-time-picker');await click('#taTimeCancel');
  return {layout,presets,cancelled_without_request:true,seven_days_allowed:true,seven_days_plus_minute_rejected:true,values,submitted:q};
 },true);
 await check('pagination, amount and dimension drilldown stay local',async()=>{
  await click('#taNext');await waitFor("document.querySelectorAll('[data-ta-detail]').length===2");
  await click('[data-ta-amount]');await waitFor("document.getElementById('taScope').innerText.includes('customer_wallet')");
  const money=requests.filter(r=>r.path.endsWith('detection/query')).at(-1).body;assert.equal(money.method,'historical_formula_v1');assert.equal(money.unit,'USD');
  await select('#taDimension',3);await click('[data-ta-dimension]');await waitFor("document.getElementById('taScope').innerText.includes('#2')");
  assert.equal(requests.filter(r=>r.path.endsWith('detection/query')).at(-1).body.user_id,2);
  await screenshot('02-drilldown');
 });
 await check('frozen detail and first revision, no source query on expand',async()=>{
  await click('[data-ta-detail]');await waitFor("document.getElementById('taDetailBody').innerText.includes('为什么命中')");
  await click('#taOriginal');await waitFor("document.getElementById('taDetailBody').innerText.includes(' / 1')");
  await click('#taDetailBody details:nth-of-type(2)>summary');
  await click('#taDetailBody .ta-detail-evidence > summary');
  const c=await evaluate("document.getElementById('taDetailBody').innerText");assert.match(c,/不是纯正文/);assert.match(c,/null/);assert.match(c,/缺失/);assert.match(c,/不可计算/);
  assert.match(c,/fixture-request-10/);assert.match(c,/upstream_request_id:source_missing/);assert.match(c,/fixture-epoch:10/);assert.doesNotMatch(c,/unique \/ pending/);
  const styles=await evaluate(`(()=>{
   const dlg=document.getElementById('taDetail'),s=getComputedStyle(dlg);
   return {dialog:s.backgroundColor,backdrop:getComputedStyle(dlg,'::backdrop').backgroundColor,theme:document.documentElement.dataset.theme,themeSurfaceRGB:s.getPropertyValue('--crg-19202d').trim(),css:[...document.styleSheets].filter(x=>x.href).map(x=>[new URL(x.href).pathname,x.cssRules.length])}
  })()`);
  assert.ok(styles.themeSurfaceRGB && !['transparent','rgba(0, 0, 0, 0)'].includes(styles.dialog));
  assert.ok(!['transparent','rgba(0, 0, 0, 0)'].includes(styles.backdrop));
  for(const css of ['/theme-tokens.css','/theme.css','/token-anomaly.css'])assert.ok(styles.css.some(([url,rules])=>url===css&&rules>0),css);
  await screenshot('03-frozen-detail');await click('#taDetailClose');return styles;
 });
 await check('real 30 second Token refresh retains pages, focus, fixed range and downloadable receipt',async()=>{
  scenario='refresh';await click('#taRefresh');await waitFor("document.getElementById('taList').getAttribute('aria-busy')==='false'");
  if(await evaluate("!document.getElementById('taNext').disabled")){await click('#taNext');await waitFor("document.querySelectorAll('[data-ta-detail]').length===2")}
  if(!await evaluate("document.getElementById('taMore').open"))await click('#taMore>summary');
  await click('[data-ta-select]');await select('#taTarget',1);await click('#taExportConfirm');await click('#taCreateExport');
  await waitFor("!document.getElementById('taDownloadExport').disabled");
  const generated=requests.filter(r=>r.path==='/anomalies/token/exports');
  const selected=generated.at(-1).body.selection;
  assert.equal(selected.length,1);assert.equal(selected[0].revision,2);assert.equal(generated.at(-1).body.target_id,'supplier-fixture');
  await click('[data-ta-detail]');await waitFor("document.getElementById('taDetail').open&&document.getElementById('taDetailBody').innerText.includes('为什么命中')");
  await evaluate("document.getElementById('taOriginal').focus({preventScroll:true})");
  const snapshot=`({range:${rangeInputs},model:document.getElementById('taModel').value,rows:document.querySelectorAll('[data-ta-detail]').length,focus:document.activeElement.id,scroll:scrollY,open:document.getElementById('taDetail').open,detail:document.getElementById('taDetailBody').innerHTML,receipt:document.getElementById('taExportResult').textContent,download:!document.getElementById('taDownloadExport').disabled,checked:document.querySelectorAll('[data-ta-select]:checked').length,target:document.getElementById('taTarget').value})`;
  const before=await evaluate(snapshot),updated=await evaluate("document.getElementById('taUpdated').textContent"),start=requests.length;
  assert.equal(before.checked,1);assert.equal(before.download,true);assert.ok(before.receipt);
  const generations=autoGeneration,waitStart=Date.now();await pause(30100);
  await waitFor("document.getElementById('taUpdated').textContent!=="+JSON.stringify(updated)+"&&document.getElementById('taList').getAttribute('aria-busy')==='false'");
  await pause(100);const after=await evaluate(snapshot);assert.deepEqual(after,before);assert.ok(autoGeneration>generations);
  const refreshed=requests.slice(start);for(const p of ['health','detection/health','detection/query'])assert.ok(refreshed.some(r=>r.path==='/anomalies/token/'+p));
  // The host dashboard also polls its existing local overview. Token refresh
  // must not add any production log/query endpoint to that baseline.
  assert.ok(refreshed.every(r=>r.path.startsWith('/anomalies/token/')||['/data','/trend/long'].includes(r.path)));assert.ok(refreshed.some(r=>r.body.after_id===10));
  const query=refreshed.find(r=>r.path.endsWith('detection/query')).body;
  assert.equal(query.model,before.model);assert.equal(query.from,generated.at(-1).body.from);assert.equal(query.to,generated.at(-1).body.to);
  assert.equal(requests.filter(r=>r.path==='/anomalies/token/exports').length,generated.length);
  await screenshot('08-auto-refresh');await click('#taDetailClose');await click('#taDownloadExport');
  await waitFor("document.getElementById('taExportResult').innerText.includes('已下载')");
  const deadline=Date.now()+5000;while(!readdirSync(downloads).some(n=>n.endsWith('.zip'))&&Date.now()<deadline)await pause(50);
  const zip=readdirSync(downloads).find(n=>n.endsWith('.zip'));assert.ok(zip,'browser wrote the download');
  assert.equal(readFileSync(path.join(downloads,zip)).readUInt32LE(0),0x06054b50);
  assert.ok(requests.some(r=>r.path==='/anomalies/token/exports/'+receipt.id+'/download'));
  await click('[data-ta-select]:checked');await select('#taTarget',0);
  if(await evaluate("document.getElementById('taExportConfirm').checked"))await click('#taExportConfirm');
  scenario='complete';return {before,after,refreshed:refreshed.map(r=>r.path),autoGeneration,waited_ms:Date.now()-waitStart,download_bytes:readFileSync(path.join(downloads,zip)).length};
 },true);
 await check('hidden browser tab stops Token polling and resumes on return',async()=>{
  const other=await call('Target.createTarget',{url:origin+'/visibility-fixture'},null);
  try{
   await call('Target.activateTarget',{targetId:other.targetId},null);await waitFor('document.hidden');
   await pause(200);const before=requests.filter(r=>r.path.startsWith('/anomalies/token/')).length;
   await pause(31500);assert.equal(requests.filter(r=>r.path.startsWith('/anomalies/token/')).length,before);
   await call('Target.activateTarget',{targetId},null);await waitFor('!document.hidden');
   const until=Date.now()+5000;while(Date.now()<until&&requests.filter(r=>r.path.startsWith('/anomalies/token/')).length===before)await pause(50);
   assert.ok(requests.filter(r=>r.path.startsWith('/anomalies/token/')).length>before);return {hiddenRequests:0};
  }finally{await call('Target.closeTarget',{targetId:other.targetId},null);await call('Target.activateTarget',{targetId},null)}
 });
 await check('local formula confirmation is distinct from upstream billing truth',async()=>{
  scenario='assessment';await completeQuery(()=>click('#taRefresh'));
  await click('[data-ta-detail]');await waitFor("document.querySelector('.ta-assessment')!==null");
  const content=await evaluate("document.querySelector('.ta-assessment').innerText");
  for(const expected of ['上游真实 Token 与扣账未确认','不是正文大小或输入 Token','9007199254740993','9007199254740992','具体证据缺口'])assert.ok(content.includes(expected));
  assert.doesNotMatch(await evaluate("document.querySelector('#taDetailBody>.ta-warning').innerText"),/异常候选，待核查/);
  await screenshot('09-evidence-level');await click('#taDetailClose');scenario='complete';
 });
 await check('controlled selection, frozen export and actual local download',async()=>{
  await click('[data-ta-select]');await select('#taTarget',1);await click('#taExportConfirm');await click('#taCreateExport');
  await waitFor("!document.getElementById('taDownloadExport').disabled");
  const req=requests.filter(r=>r.path==='/anomalies/token/exports').at(-1).body;assert.equal(req.target_id,'supplier-fixture');assert.equal(req.selection.length,1);assert.equal(req.selection[0].revision,2);assert.equal(req.include_customer_pricing,false);
  await click('#taDownloadExport');await waitFor("document.getElementById('taExportResult').innerText.includes('已下载')");await pause(250);
  assert.ok(readdirSync(downloads).some(n=>n.endsWith('.zip')));await screenshot('04-export');return req;
 });
 await check('export target changed in flight cannot expose obsolete download',async()=>{
  scenario='slow-export';await click('#taCreateExport');await select('#taTarget',2);await pause(850);assert.equal(await evaluate("document.getElementById('taDownloadExport').disabled"),true);scenario='complete';
 });
 await check('query errors, empty and rapid refresh keep controls usable',async()=>{
  scenario='error';await click('#taRefresh');await waitFor("!document.getElementById('taError').hidden");assert.equal(await evaluate("document.getElementById('taFromDate').disabled"),false);
  scenario='empty';await click('#taRefresh');await waitFor("document.getElementById('taList').innerText.includes('当前筛选没有匹配记录')");
  assert.match(await evaluate("document.getElementById('taCoverage').innerText"),/采集未启用/);
  scenario='slow';await click('#taRefresh');await pause(40);scenario='complete';await click('#taRefresh');await pause(900);
  assert.doesNotMatch(await evaluate("document.getElementById('taList').innerText"),/stale-response/);
  assert.match(await evaluate("document.getElementById('taList').innerText"),/测试客户/);
 });
 await check('old model page switch and return keep Token filters and lifecycle',async()=>{
  await click('.monitor-sidebar [data-tab="model-statistics"]');await waitFor("!document.getElementById('tab-model-statistics').hidden");
  await click('.monitor-sidebar [data-tab="anomalies"]');await waitFor("document.querySelector('[data-ta-detail]')!==null");
  assert.equal(await evaluate("document.getElementById('taModel').value"),'fixture-model');
 });
 await check('dark and narrow, scrollable tables and clickable details',async()=>{
  const sizes=[];
  for(const width of [390,320]){
   await call('Emulation.setDeviceMetricsOverride',{width,height:850,deviceScaleFactor:1,mobile:false});
   await evaluate("document.body.setAttribute('theme-mode','dark')");
   const layout=await evaluate("({width:innerWidth,scroll:document.documentElement.scrollWidth,color:getComputedStyle(document.getElementById('taFromDate')).color,background:getComputedStyle(document.getElementById('taFromDate')).backgroundColor,controls:[...document.querySelectorAll('#taFilters [data-ta-window],#taFilters [data-ta-today],#taCandidateOnly,#taFilters button[type=submit]')].map(e=>({text:e.textContent.trim(),left:e.getBoundingClientRect().left,right:e.getBoundingClientRect().right,width:e.getBoundingClientRect().width}))})");
   assert.ok(layout.scroll<=width,JSON.stringify(layout));assert.notEqual(layout.color,layout.background);
   assert.ok(layout.controls.every(e=>e.width>0&&e.left>=0&&e.right<=width));
   await click('[data-ta-picker="taFrom"]');await waitFor("document.getElementById('taTimeDialog').open");
   const box=await evaluate("(()=>{const e=document.getElementById('taTimeDialog'),r=e.getBoundingClientRect();return {left:r.left,right:r.right,scroll:e.scrollWidth,width:e.clientWidth}})()");
   assert.ok(box.left>=0&&box.right<=width&&box.scroll<=box.width,JSON.stringify(box));layout.picker=box;
   await click('#taTimeCancel');await click('[data-ta-picker="taTo"]');await click('#taTimeApply');
   await click('[data-ta-detail]');await waitFor("document.getElementById('taDetail').open");
   await screenshot('05-detail-'+width);await click('#taDetailClose');await evaluate("document.getElementById('taPresets').scrollIntoView({block:'start'})");await screenshot('06-page-'+width);sizes.push(layout);
  }return sizes;
 },true);
 await check('Token detail opens the selected usage log',async()=>{
  await click('[data-ta-detail]');await waitFor("document.getElementById('taDetail').open");await click('#taUsageLog');
  await waitFor("!document.getElementById('tab-usage-logs').hidden && !ulModal.hidden && ulModalBody.querySelector('.ul-raw pre')");
  const raw=await evaluate("JSON.parse(ulModalBody.querySelector('.ul-raw pre').textContent)");
  assert.equal(raw.id,'10');assert.equal(raw.source_epoch,epoch);
  assert.equal(requests.filter(r=>r.path==='/usage-logs/detail').length,1);await click('#ulModalClose');return {id:raw.id};
 });
 await check('an explicit troubleshooting prefill remains zero-query across real timers, focus and page reactivation',async()=>{
  await call('Emulation.setDeviceMetricsOverride',{width:1280,height:950,deviceScaleFactor:1,mobile:false});
  await evaluate("window.logChainOpen({preset:'token_local_review',user_id:'2'})");
  await evaluate("window.dispatchEvent(new Event('focus'));document.dispatchEvent(new Event('visibilitychange'))");
  await click('.monitor-sidebar [data-tab="model-statistics"]');await click('.monitor-sidebar [data-tab="logchain"]');
  await pause(32000);
  assert.equal(requests.filter(r=>r.path==='/logchain/requests').length,0);
  await click('#lcApply');await waitFor("document.querySelector('tr[data-lc-id]')!==null");
  return {submittedQueries:requests.filter(r=>r.path==='/logchain/requests').length};
 });
 await check('pending_delivery survives multiple real refresh cycles and completes with evidence',async()=>{
  await click('tr[data-lc-id="10"]');await click('[data-lc-cw="10"]');
  await waitFor("document.getElementById('lcTableBody').innerText.includes('等待 CloudFront 日志投递')");
  const before=requests.filter(r=>r.path==='/logchain/requests').length;
  await pause(70000);
  assert.equal(requests.filter(r=>r.path==='/logchain/requests').length,before);
  assert.equal(await evaluate("document.querySelector('[data-lc-cw-cancel=\"10\"]')!==null"),true);
  assert.ok(requests.filter(r=>r.path==='/logchain/investigations/fixture-task-1').length>=2);
  diagnosisStatus='complete';await waitFor("document.getElementById('lcTableBody').innerText.includes('已完成')",65000);
  await click('tr[data-lc-id="10"]');await evaluate("window.dispatchEvent(new Event('focus'))");await pause(500);
  await click('tr[data-lc-id="10"]');assert.match(await evaluate("document.getElementById('lcTableBody').innerText"),/已完成/);
  await screenshot('07-task-complete');
 });
 await check('active task blocks filter replacement, stays cancellable and releases after cancel',async()=>{
  await click('[data-lc-cw="10"]');await waitFor("document.querySelector('[data-lc-cw-cancel=\"10\"]')!==null");
  const before=requests.filter(r=>r.path==='/logchain/requests').length;
  await select('#lcStream',1);await pause(200);
  assert.equal(requests.filter(r=>r.path==='/logchain/requests').length,before);
  assert.match(await evaluate("document.getElementById('lcError').innerText"),/完成或取消/);
  await click('[data-lc-cw-cancel="10"]');await waitFor("document.getElementById('lcTableBody').innerText.includes('已取消')");
  await select('#lcStream',1);await pause(200);assert.ok(requests.filter(r=>r.path==='/logchain/requests').length>before);
 });
 assert.equal(external.length,0);assert.equal(exceptions.length,0,JSON.stringify(exceptions));
 assert.ok(requests.filter(r=>r.method==='POST').every(r=>r.path.startsWith('/anomalies/token/')||r.path.startsWith('/logchain/investigations')));
}catch(e){releaseReport();releaseHealth();failure=e;try{await screenshot('99-failure')}catch{}console.error(e.stack);process.exitCode=1}
finally{
 clearTimeout(watchdog);
 writeFileSync(path.join(out,'browser-results.json'),JSON.stringify({scope:'Repository page/JS/CSS; real Chrome mouse and keyboard, synthetic loopback API. No 8204, production, real SMTP or source scans.',browser:version?.product,profile,servedAssets,checks,requests,exceptions,external,consoleErrors,failure:failure?.stack},null,2));
 try{await call('Browser.close',{},null)}catch{browser.kill()}
 for(const p of pending.values())clearTimeout(p.timer);server.closeAllConnections();server.close();
 for(let i=0;i<50&&browser.exitCode===null;i++)await pause(100);
 if(browser.exitCode===null)browser.kill();
 for(const dir of [profile,browserTemp,downloads]){if(!path.resolve(dir).startsWith(scratch+path.sep))throw Error('Cleanup scope mismatch');rmSync(dir,{recursive:true,force:true,maxRetries:5,retryDelay:250})}
}
