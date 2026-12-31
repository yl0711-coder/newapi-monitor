// Opt-in. From repo root pass a Linux monitor.test built with go test -c,
// a new evidence filename, and a fresh disposable Chrome profile directory.
// The application runs over stdio only in a network-disabled container.
// Only local synthetic fixtures are served to the browser.
import {spawn} from 'node:child_process'
import {once} from 'node:events'
import {readFileSync,existsSync,writeFileSync} from 'node:fs'
import {createServer} from 'node:http'
import {resolve} from 'node:path'
import {createInterface} from 'node:readline'
import {setTimeout as pause} from 'node:timers/promises'
import assert from 'node:assert/strict'
const [testFile,out,profile]=process.argv.slice(2)
assert.ok(testFile&&out&&profile,'Expected test binary, evidence JSON path, fresh Chrome profile path')
assert.ok(existsSync(testFile)&&!existsSync(profile)&&!existsSync(out),'Use a new profile and evidence file')
const image='public.ecr.aws/docker/library/golang:1.26.11-alpine3.23'
const bin=resolve(testFile)
const go=spawn('docker',['run','-i','--rm','--pull=never','--network','none','--read-only','--cap-drop','ALL','--security-opt','no-new-privileges','--memory','512m','--tmpfs','/tmp:rw,noexec,nosuid,nodev,size=3g','--mount','type=bind,source='+bin+',target=/test,readonly','-e','MONITOR_TEST_WB_STDIO=1','-e','GIN_MODE=release','-e','ZONEINFO=/usr/local/go/lib/time/zoneinfo.zip',image,'/test','-test.run','^TestWorkbenchBrowserBridge$','-test.timeout','300s'],{windowsHide:true})
const queue=[],log=[],errors=[],passes=[]
go.stderr.on('data',b=>console.error(String(b).slice(-300)))
go.on('exit',code=>{if(code)console.error('fixture exited',code)})
createInterface({input:go.stdout}).on('line',line=>{
 const m=line.match(/^WB-RESULT (\d+) (.*)$/);if(m)queue.shift()([+m[1],Buffer.from(m[2],'base64')])
 else if(line.includes('FAIL')) console.error(line)
})
const api=(Path,Method='GET',Body='',Proof='')=>new Promise(resolve=>{queue.push(resolve);go.stdin.write(JSON.stringify({Path,Method,Body,Proof})+'\n')})
let hold='',held=false,release,partialMoney=false
const cardRequests=[]
const server=createServer(async(req,res)=>{
 if(req.headers.host!=='127.0.0.1:'+server.address().port){res.writeHead(403);res.end();return}
 const path=req.url.split('?')[0],t=Date.now()
 let bytes=Buffer.from('{}'),code=200,mime='application/json'
 if(path==='/'||/^\/(seedance|alert-center)\//.test(path)){
 const chunks=[]
 for await(const c of req)chunks.push(c)
 ;[code,bytes]=await api(req.url,req.method,Buffer.concat(chunks).toString(),req.headers['x-monitor-csrf']||'')
 if(path==='/')mime='text/html;charset=utf-8'
 if(hold&&path.endsWith(hold)){held=true;hold='';await new Promise(r=>{release=r})}
 log.push([path,code,Date.now()-t])
 }else if(/^\/[\w.-]+\.(css|js)$/.test(path)){
 const name=path.slice(1),file=[name,name.replaceAll('-','_'),name.replace('.js','.production.min.js'),name.replace(/\.(css|js)$/,'.min.$1')].map(f=>'monitor/'+f).find(existsSync)
 mime=name.endsWith('css')?'text/css':'application/javascript'
 if(file){bytes=readFileSync(file);if(name==='customer-analysis.js')bytes=Buffer.concat([readFileSync('monitor/customer_analysis_panels.js'),Buffer.from('\n'),bytes])}
 else bytes=Buffer.from('')
 }else if(path==='/customer-health/groups/update'){
   const chunks=[]
   for await(const c of req)chunks.push(c)
   const payload=JSON.parse(Buffer.concat(chunks).toString())
   assert.deepEqual(Object.keys(payload).sort(),['id','monthly_card','request_id'])
   assert.equal(payload.id,1)
   assert.equal(req.headers['idempotency-key'],payload.request_id)
   cardRequests.push(payload.monthly_card)
   if(cardRequests.length===1){code=503;bytes=Buffer.from(JSON.stringify({error:'模拟保存失败'}))}
   else [code,bytes]=await api(path,'POST',JSON.stringify(payload))
   log.push([path,code,Date.now()-t])
 }else if(path==='/customer-health/report'){
   const [status,groups]=await api('/customer-health/groups')
   assert.equal(status,200)
   const list=JSON.parse(groups).groups
   assert.deepEqual(list.map(g=>[g.id,g.name,g.members]),[[1,'fixture 1',1],[2,'fixture 2',1]])
   const monthlyMoney=list[0].monthly_card
   log.push([path,code,Date.now()-t])
   const now=Math.floor(Date.now()/1000)
   const rows=[1,2].map(group_id=>({
     group_id,monthly_card:monthlyMoney&&group_id===1,members:[{user_id:group_id,username:'fixture',balance:{state:'current',usd:100,captured_at:now-60}}],company:'fixture '+group_id,metrics_ready:true,stability_pct:group_id===1?99:50,spend_through_ts:now,
     company_balance:{state:partialMoney?'partial':group_id===1?'low':'sufficient',verified_usd:group_id===1?100:1234567890.12,today_comparison:group_id===1?'not_below':'below',earliest_balance_ts:now-60,verified_members:1,members:2},
     spend_pattern:{day_type:'weekday',weekday:{full:{n:9,median_usd:250}},profile:'间歇使用',active_days:5,reference_dates:Array(9).fill('fixture'),days:group_id===1?[{date:'2026-12-10',state:'complete',net_usd:1234}]:[],decision:'unknown',observation:'上周同期也偏低，先观察'}
   }))
   bytes=Buffer.from(JSON.stringify({generated_at:now,rows,time_zone:'Asia/Shanghai'}))
 }else if(path==='/me')bytes=Buffer.from(JSON.stringify({name:'support',role:100,is_root:true,is_admin:true}))
 res.writeHead(code,{'Content-Type':mime,'Cache-Control':'no-store'});res.end(bytes)
})
server.listen(0,'127.0.0.1')
await once(server,'listening')
const chrome=spawn(process.env.CHROME_BIN||'C:/Program Files/Google/Chrome/Application/chrome.exe',['--headless=new','--no-first-run','--disable-background-networking','--disable-sync','--disable-extensions','--disable-default-apps','--no-default-browser-check','--disable-component-update','--disable-gpu','--disable-breakpad','--disable-crash-reporter','--disable-features=OptimizationHints','--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1','--user-data-dir='+resolve(profile),'--remote-debugging-pipe'],{stdio:['ignore','ignore','ignore','pipe','pipe'],windowsHide:true})
let seq=0,tail='',sessionId,records=[],ids=[]
const pending=new Map()
chrome.stdio[4].setEncoding('utf8').on('data',s=>{
 const chunks=(tail+s).split('\0');tail=chunks.pop()
 for(const fragment of chunks){
 const o=JSON.parse(fragment)
 if(o.id){pending.get(o.id)?.(o);pending.delete(o.id)}
 if(o.method==='Runtime.exceptionThrown')errors.push(o.params.exceptionDetails.exception?.description?.slice(0,200))
 }
})
const rpc=(method,params={},tab=sessionId)=>new Promise((ok,fail)=>{
 const id=++seq
 const timer=setTimeout(()=>fail(Error(method)),22000)
 pending.set(id,r=>{clearTimeout(timer);if(r.error)fail(Error(r.error.message));else ok(r.result)})
 chrome.stdio[3].write(JSON.stringify({method,id,sessionId:tab||undefined,params})+'\0')
})
const evaluate=async expression=>{
 const r=await rpc('Runtime.evaluate',{expression,awaitPromise:true,returnByValue:true})
 if(r.exceptionDetails)throw Error(r.exceptionDetails.exception.description)
 return r.result.value
}
async function wait(label,condition){
 for(let i=0;i<130;i++){
 if(await (typeof condition==='string'?evaluate(condition):condition())){passes.push(label);console.log('PASS',label);return}
 await pause(85)
 }
 throw Error('timeout '+label)
}
async function create(customer,alias){
 await evaluate("sdNew.closest('details').open=true;sdNew.Customer.value='"+customer+"';sdNew.Alias.value='"+alias+"';sdNew.Account.value='pool';sdNew.Project.value='demo';sdNew.Model.value='demo';sdNew.Identifier.value='server';sdNew.requestSubmit()")
 await wait('delivery '+alias,"window.sdOpen&&sdDelivery.innerText.includes('"+alias+"')&&sdRows.innerText.includes('"+alias+"')&&!window.sdAdd&&!location.hash.includes('case=')")
 await evaluate("sdOpen.closest('details').open=true;sdOpen.requestSubmit()")
 await wait('case '+alias,"window.sdAdd&&location.hash.includes('case=')&&sdCases.querySelector('button')!=null")
 ids.push(await evaluate("location.hash.split('case=')[1]"))
}
const select=alias=>evaluate("[...sdRows.querySelectorAll('button')].find(b=>b.innerText.includes('"+alias+"')).click()")
async function openCase(i){
 await wait('list '+i,"sdCases.innerText.includes('"+ids[i].slice(0,8)+"')")
 await evaluate("sdCases.querySelector('button').click()")
 await wait('open '+i,"!!window.sdAdd&&location.hash.endsWith('"+ids[i]+"')")
}
const navChecks=[]
async function compareNavigation(width,collapsed,theme){
 const mobile=width<900
 await rpc('Emulation.setDeviceMetricsOverride',{width,height:1100,deviceScaleFactor:1,mobile})
 const scope=mobile?'.monitor-mobile-tabs':'.monitor-nav'
 const selector=id=>scope+' [data-tab="'+id+'"]'
 const read=id=>evaluate(`(() => {
    const button=document.querySelector('${selector(id)}'),s=getComputedStyle(button)
    const keys=['backgroundColor','color','fontFamily','fontWeight','fontSize','lineHeight','border','borderBottom','borderRadius','padding','margin','gap','textAlign']
    return Object.fromEntries(keys.map(k=>[k,s[k]]))
  })()`)
 await evaluate(`document.documentElement.dataset.theme='${theme}';document.body.toggleAttribute('theme-mode',false);if('${theme}'==='dark')document.body.setAttribute('theme-mode','dark');document.querySelector('.monitor-shell').classList.toggle('sidebar-collapsed',${collapsed})`)
 const ids=['alerts','seedance','alert-center']
 const setActive=active=>evaluate(`document.querySelectorAll('${scope} .tab').forEach(t=>t.classList.toggle('active',${active}&&['alerts','seedance','alert-center'].includes(t.dataset.tab)))`)
 const results={width,collapsed,theme}
 const move=(x,y)=>rpc('Input.dispatchMouseEvent',{type:'mouseMoved',x,y})
 await move(width-5,1)
 for(const active of [false,true]){
  await setActive(active)
  await pause(200)
  const base=await read(ids[0])
  for(const id of ids.slice(1))assert.deepEqual(await read(id),base,'nav '+id+' '+width+' active='+active)
  if(!active)assert.equal(base.backgroundColor,'rgba(0, 0, 0, 0)')
  results[active?'active':'default']=base
 }
 await setActive(false)
 for(const id of ids){
  const [x,y]=await evaluate(`(() => {const el=document.querySelector('${selector(id)}');el.scrollIntoView({block:'center',inline:'center',behavior:'instant'});const b=el.getBoundingClientRect();return [b.x+b.width/2,b.y+b.height/2]})()`)
  await move(x,y)
  await wait('hover '+theme+' '+width+' '+id,`document.querySelector('${selector(id)}').matches(':hover')`)
  await pause(180)
  const style=await read(id)
  if(results.hover)assert.deepEqual(style,results.hover)
  else results.hover=style
 }
 await move(width-5,1)
 await rpc('Input.dispatchKeyEvent',{type:'keyDown',key:'Tab',code:'Tab',windowsVirtualKeyCode:9})
 await rpc('Input.dispatchKeyEvent',{type:'keyUp',key:'Tab',code:'Tab',windowsVirtualKeyCode:9})
 for(const id of ids.slice(1)){
  const focus=await evaluate(`(() => {const el=document.querySelector('${selector(id)}');el.focus();const s=getComputedStyle(el);return el.matches(':focus-visible')&&[s.outlineStyle,s.outlineWidth,s.outlineColor]})()`)
  assert.deepEqual(focus.slice(0,2),['solid','2px'])
  if(results.focus)assert.deepEqual(focus,results.focus)
  results.focus=focus
 }
 navChecks.push(results)
 await evaluate(`document.activeElement.blur();document.querySelectorAll('${scope} .tab').forEach(t=>t.classList.toggle('active',t.dataset.tab==='customer-health'))`)
}
const evidence=code=>evaluate("sdAdd.Code.value='"+code+"';sdAdd.HTTP.value='429';sdAdd.Text.value='Task not queued';sdAdd.requestSubmit()")
try{
 const {targetId}=await rpc('Target.createTarget',{url:'about:blank'})
 sessionId=(await rpc('Target.attachToTarget',{targetId,flatten:true})).sessionId
 await rpc('Page.enable');await rpc('Runtime.enable')
 await rpc('Page.navigate',{url:'http://127.0.0.1:'+server.address().port+'/#tab=seedance'})
 await wait('seedance',"!!window.sdNew")
 await create('A','alpha')
 await evidence('RateLimitExceeded')
 await wait('structured evidence',"sdEvidence.innerText.includes('创建受限')&&!sdEvidence.innerText.includes('已排队')")
 await evaluate("sdSpec.closest('details').open=true;sdSpec.Scenario.value='failure';sdSpec.requestSubmit()")
 await wait('preview',"!!sdPreview.querySelector('button')")
 await evaluate("sdDraft.value='old';sdPreview.querySelector('button').click()")
 await wait('confirm',"sdTimeline.innerText.includes('已受理')||sdTimeline.innerText.includes('排队')")
 await create('A','second')
 await evidence('ConcurrencyLimitExceeded')
 await wait('second evidence',"sdEvidence.innerText.includes('并发')")
 await create('B','beta')
 await evidence('RateLimitExceeded')
 await wait('customer B',"sdEvidence.innerText.includes('创建受限')")
 await select('second')
 await wait('slow case list',"sdCases.innerText.includes('"+ids[1].slice(0,8)+"')")
 hold='/cases/'+ids[1]
 await evaluate("sdCases.querySelector('button').click()")
 await wait('old case response delayed',()=>held)
 await select('alpha')
 await openCase(0)
 release();await pause(400)
 await wait('old case response fenced',"location.hash.endsWith('"+ids[0]+"')&&sdCase.innerText.includes('"+ids[0]+"')")
 held=false;hold='/report'
 await evaluate("document.querySelector('[data-action=draft]').click()")
 await wait('draft delayed',()=>held)
 await select('second')
 await wait('draft, timeline & URL cleared',"!window.sdDraft&&!window.sdTimeline&&!window.sdPreview&&!location.hash.includes('case=')")
 await openCase(1)
 await evaluate("sdDraft.value='new'")
 release();await pause(400)
 assert.equal(await evaluate("sdDraft.value"),'new')
 held=false;hold='/preview'
 await evaluate("sdSpec.closest('details').open=true;sdSpec.requestSubmit()")
 await wait('preview delayed',()=>held)
 await select('beta');await select('alpha');await select('second');await select('beta')
 await openCase(2)
 release();await pause(400)
 await wait('late preview fenced',"!sdPreview.textContent&&location.hash.endsWith('"+ids[2]+"')")
 await evidence('ConcurrencyLimitExceeded')
 await wait('correct final case',"sdEvidence.innerText.includes('并发')")
 records=JSON.parse((await api('/__verify'))[1].toString())
 assert.deepEqual(records.map(x=>[x.Customer,x.Alias,x.CaseID]),[['A','alpha',ids[0]],['A','second',ids[1]],['B','beta',ids[2]],['B','beta',ids[2]]])
 await wait('SQLite case IDs',()=>new Set(ids).size===3)
 await select('alpha')
 await openCase(0)
 await wait('original accepted',"sdTimeline.innerText.includes('已受理')")
 await api('/__poll')
 await evaluate("sdRuns.querySelector('button').click()")
 await wait('v1 failed',"sdTimeline.innerText.includes('执行失败')&&sdAdd.RunID.value.length===32")
 const before=await evaluate('sdAdd.RunID.value')
 await evaluate("sdReplace.closest('details').open=true;sdReplace.Identifier.value='server';sdReplace.Key.value=crypto.randomUUID();sdReplace.requestSubmit()")
 await wait('replace v2',"sdDelivery.innerText.includes('v2')&&!window.sdAdd")
 await openCase(0)
 await wait('historical v1',"!!document.querySelector('[data-action=parent]')&&sdAdd.RunID.value==='"+before+"'")
 await evaluate("document.querySelector('[data-action=parent]').click()")
 await wait('parent copied',"sdSpec.Parent.value==='"+before+"'")
 await evaluate("document.querySelector('[data-action=another]').click()")
 await wait('intent',"sdPreview.textContent.includes('新意图')")
 await evaluate("sdSpec.Scenario.value='success';sdSpec.requestSubmit()")
 await wait('v2 preview',"sdPreview.textContent.includes('v2')&&!!sdPreview.querySelector('button')")
 await evaluate("sdPreview.querySelector('button').click()")
 await wait('v2 accepted',"sdTimeline.innerText.includes('已受理')&&sdAdd.RunID.selectedOptions[0].text.includes('v2')")
 await api('/__poll')
 await evaluate("sdRuns.querySelector('button').click()")
 await wait('v2 succeeded',"sdTimeline.innerText.includes('生成成功')&&sdAdd.RunID.selectedOptions[0].text.includes('v2')")
 const after=await evaluate('sdAdd.RunID.value')
 assert.notEqual(before,after)
 await evaluate("sdAdd.Source.value='customer';sdAdd.Stage.value='callback';sdAdd.HTTP.value='500';sdAdd.requestSubmit()")
 await wait('v2 callback',"sdEvidence.innerText.includes('HTTP 500')&&sdTimeline.innerText.includes('客户反馈回调失败')")
 await evaluate("sdPair.Before.value='"+before+"';sdPair.After.value='"+after+"';sdPair.requestSubmit()")
 await wait('generation and callback distinct',"sdVerdict.innerText.includes('生成已成功')&&sdVerdict.innerText.includes('客户反馈回调失败')")
 records=JSON.parse((await api('/__verify'))[1].toString())
 assert.equal(records.length,5)
 assert.deepEqual(records.map(r=>r.Version),[1,1,1,1,2])
 assert.deepEqual([records[4].Customer,records[4].CaseID,records[4].RunID,records[4].HTTP],['A',ids[0],after,500])
 await wait('network offline',"sdNet.textContent.includes('未验证网络')&&!sdNet.textContent.includes('已验证')")
 await evaluate("sdAdd.Source.value='customer';sdAdd.Stage.value='callback';sdAdd.HTTP.value='200';sdAdd.Code.value='PermissionDenied';sdAdd.requestSubmit()")
 await wait('callback conflict',"sdEvidence.innerText.includes('业务错误冲突')&&sdTimeline.innerText.includes('冲突')&&!sdTimeline.innerText.includes('回调成功')")
 for(const audience of ['customer','upstream']){
  await evaluate("document.querySelector('[data-action=draft][data-id="+audience+"]').click()")
  await wait('safe '+audience+" draft","sdDraft.dataset.audience==='"+audience+"'&&sdDraft.value.includes('冲突')&&!sdDraft.value.includes('回调成功')")
 }
 await evaluate("sdRuns.querySelectorAll('button')[1].click()")
 await wait('v1 evidence isolated',"sdAdd.RunID.value==='"+before+"'&&sdTimeline.innerText.includes('执行失败')&&!sdTimeline.innerText.includes('客户反馈回调失败')")
 await evaluate("sdAdd.Source.value='upstream';sdAdd.Stage.value='lookup';sdAdd.Identifier.value='matched';sdAdd.HTTP.value='';sdAdd.Code.value='';sdAdd.Text.value=JSON.stringify({http_status:200,status:'failed',error:{code:'TaskFailed'}});sdAdd.Text.dispatchEvent(new Event('input',{bubbles:true}))")
 await wait('task terminal preview',"sdAdd.querySelector('output').textContent.includes('failed')")
 await evaluate("sdAdd.requestSubmit()")
 await wait('lookup succeeded but generation failed',"sdEvidence.innerText.includes('本次查询成功，任务终态为 failed')&&sdEvidence.innerText.includes('TaskFailed')")
 // This delivery has a synthetic credential and no contract, Monitor
 // egress or paid provider. Saving inventory cannot authorize a request.
 await evaluate("sdNew.closest('details').open=true;sdNew.Customer.value='A';sdNew.Alias.value='offline';sdNew.Provider.value='ark';sdNew.Account.value='demo';sdNew.Project.value='demo';sdNew.Model.value='demo';sdNew.Key.value=crypto.randomUUID();sdNew.requestSubmit()")
 await wait('unverified Monitor egress',"!!window.sdPolicy&&sdNet.innerText.includes('出口证明 未知')&&!sdNet.innerText.includes('上游放行 已确认')")
 await evaluate("sdPolicy.closest('details').open=true;sdPolicy.Scope.value='customer';sdPolicy.Action.value='lookup';sdPolicy.Customers.value='1.1.1.1';sdPolicy.Expires.value=new Date(Date.now()+9*3600000).toISOString().slice(0,16);sdPolicy.requestSubmit()")
 await wait('masked customer inventory',"sdNet.innerText.includes('客户已有白名单 v1 · 待确认 · 1.*.*.1')&&!sdNet.innerText.includes('1.1.1.1')&&!sdPolicy.Customers.value")
 await evaluate("sdReceipt.closest('details').open=true;sdReceipt.Scope.value='customer';sdReceipt.Action.value='lookup';sdReceipt.Expected.value='1';sdReceipt.Receipt.value='receipt-one';sdReceipt.requestSubmit()")
 const customerOnly="sdNet.innerText.includes('客户已有白名单 v1 · 已确认 · 1.*.*.1')&&sdNet.innerText.includes('不授权 Monitor')&&!sdNet.innerText.includes('上游放行 已确认')"
 await wait('receipt leaves Monitor blocked',customerOnly)
 await select('beta')
 await wait('other customer isolated',"sdDelivery.innerText.includes('beta')&&sdNet.innerText.includes('未验证网络')&&!sdNet.innerText.includes('1.*.*.1')&&!window.sdPolicy")
 await select('offline')
 await wait('customer receipt retained',customerOnly)
 await evaluate("sdRevoke.closest('details').open=true;sdRevoke.Scope.value='customer';sdRevoke.Action.value='lookup';sdRevoke.Expected.value='1';sdRevoke.requestSubmit()")
 await wait('customer revision revoked',"sdNet.innerText.includes('客户已有白名单 v1 · 已撤销')")
 await evaluate("sdPolicy.closest('details').open=true;sdPolicy.Scope.value='customer';sdPolicy.Action.value='lookup';sdPolicy.Expected.value='1';sdPolicy.Customers.value='8.8.8.8,9.9.9.9';sdPolicy.Expires.value=new Date(Date.now()+9*3600000).toISOString().slice(0,16);sdPolicy.requestSubmit()")
 await wait('replacement excludes revoked address',"sdNet.innerText.includes('客户已有白名单 v2 · 待确认 · 8.*.*.8、9.*.*.9')&&!sdNet.innerText.includes('1.*.*.1')&&!sdNet.innerText.includes('8.8.8.8')")
 await evaluate("sdReceipt.closest('details').open=true;sdReceipt.Scope.value='customer';sdReceipt.Action.value='lookup';sdReceipt.Action.dispatchEvent(new Event('input',{bubbles:true}));sdReceipt.Expected.value='1';sdReceipt.Receipt.value='receipt-two';sdReceipt.requestSubmit()")
 await wait('receipt bound to masked replacement',"sdReceipt.querySelector('output').textContent.includes('v2 · 待确认 · 2 个地址 · 客户 8.*.*.8、客户 9.*.*.9')&&document.body.innerText.includes('请核对当前修订号和地址集合')")
 await evaluate("sdReceipt.Expected.value='2';sdReceipt.requestSubmit()")
 await wait('confirmed replacement remains inventory only',"sdNet.innerText.includes('客户已有白名单 v2 · 已确认 · 8.*.*.8、9.*.*.9')&&!sdNet.innerText.includes('1.*.*.1')&&!sdNet.innerText.includes('上游放行 已确认')")
 await rpc('Emulation.setDeviceMetricsOverride',{width:390,height:844,mobile:true,deviceScaleFactor:1})
 await wait('mobile',"document.documentElement.scrollWidth<=innerWidth+1")
 await evaluate("document.querySelector('.tab[data-tab=alert-center]').click()")
 await wait('four zones',"!!window.acContent&&['客户排障','客户维护','分组治理','Token 异常'].every(t=>acContent.innerText.includes(t))")
 await evaluate("document.querySelector('[data-ac=view][data-key=events]').click()")
 await wait('events',"!!window.acFilter")
 await evaluate("acFilter.kind.value='errors';acFilter.requestSubmit()")
 await wait('event filters',()=>log.some(([path,status])=>path==='/alert-center/events'&&status===200))
 await wait('delivery history',()=>log.some(([path,status])=>path==='/alert-center/deliveries'&&status===200))
 await evaluate("document.querySelector('[data-ac=view][data-key=rules]').click()")
 await wait('integrated rules', "acContent.querySelectorAll('.ac-zone').length===4&&!acContent.hidden&&!document.querySelector('[data-key=notify]')")
 await evaluate(`window.f=acContent.querySelector('form');window.edit=(x,v)=>{x.value=v;x.dispatchEvent(new Event('input',{bubbles:true}))};edit(f.elements.byCustomerMinutes,'');f.querySelector('[data-ac=save]').click()`)
 await wait('empty rejected in place',"f.querySelector('output').innerText.includes('整数')&&document.activeElement===f.elements.byCustomerMinutes")
 await evaluate("edit(f.elements.byCustomerMinutes,'13');f.elements.enabled.click();f.elements.firstPage.click();edit(f.elements.recipients,'one@example.invalid,ONE@example.invalid');f.querySelector('[data-ac=preview]').click()")
 await wait('three triggers', "f.querySelector('output').textContent.includes('首屏原因排名')&&f.querySelector('output').textContent.includes('试算不生成')")
 await evaluate("window.other=document.getElementById('ac-maintenance');edit(other.elements.cooldownMinutes,'31');other.querySelector('[data-ac=save]').click();f.elements.recipients.focus();f.elements.recipients.setSelectionRange(2,2);window.dispatchEvent(new Event('focus'))")
 await wait('independent save', "document.getElementById('ac-maintenance').querySelector('output').textContent.includes('已保存')&&f.elements.byCustomerMinutes.value==='13'&&f.elements.recipients.selectionStart===2&&document.activeElement===f.elements.recipients")
 await evaluate("f.querySelector('[data-ac=save]').click()")
 await wait('zone persisted', "document.getElementById('ac-troubleshoot').querySelector('output').textContent.includes('已保存')&&document.getElementById('ac-troubleshoot').elements.recipients.value==='one@example.invalid'&&document.documentElement.scrollWidth<=innerWidth+1")
 await rpc('Emulation.setDeviceMetricsOverride',{width:1440,height:940,mobile:false,deviceScaleFactor:1})
 for(const key of ['governance','token']){
  await evaluate("window.zoneForm=document.getElementById('ac-"+key+"');zoneForm.elements.enabled.click();edit(zoneForm.elements.cooldownMinutes,'42');edit(zoneForm.elements.recipients,'"+key+"@example.invalid');zoneForm.querySelector('[data-ac=save]').click()")
  await wait(key+' saved', "document.getElementById('ac-"+key+"').querySelector('output').textContent.includes('已保存')&&document.getElementById('ac-"+key+"').elements.cooldownMinutes.value==='42'&&document.getElementById('ac-"+key+"').elements.recipients.value==='"+key+"@example.invalid'")
 }
 await wait('current recipient version and token limits', "document.getElementById('ac-token').textContent.includes('当前版本尚未测试')&&document.getElementById('ac-token').textContent.includes('每 24 小时最多 48 封')&&document.getElementById('ac-governance').textContent.includes('当前版本尚未测试')")
 await evaluate("document.getElementById('ac-troubleshoot').querySelector('[data-ac=records]').click()")
 await wait('area filter',"acFilter.elements.zone.value==='troubleshoot'&&!acHistory.hidden")
 await evaluate("location.hash='tab=alert-center&view=notify';window.dispatchEvent(new Event('focus'))")
 await wait('old notification link', "location.hash.endsWith('view=rules')&&!acContent.hidden&&document.getElementById('ac-troubleshoot').elements.byCustomerMinutes.value==='13'")
 await rpc('Emulation.setDeviceMetricsOverride',{width:390,height:844,mobile:true,deviceScaleFactor:1})
 await evaluate("document.querySelector('.tab[data-tab=customer-health]').click()")
 await wait('mobile balance and typical day',"chRows.querySelectorAll('[data-ch-row]').length===2&&chRows.innerText.includes('工作日典型全天净消耗')&&chRows.innerText.includes('9 天')&&chRows.innerText.includes('余额最早核实')&&chRows.innerText.includes('已用截至')")
 await wait('balance color independent of stability and today',"chRows.rows[0].querySelector('.ch-balance-low')&&!chRows.rows[0].classList.contains('lc-err')&&chRows.rows[1].classList.contains('lc-err')&&!chRows.rows[1].querySelector('.ch-balance-low')&&chRows.rows[1].querySelector('.ch-today').textContent==='余额低于今日已用'&&getComputedStyle(chRows.querySelector('.ch-balance-low b')).color!==getComputedStyle(chRows.querySelector('.ch-today')).color")
 await wait('mobile balance under chart or without chart',`(() => {
   const [a,b]=chRows.rows, notes=a.querySelector('.ch-company .ch-balance-notes'), chart=a.querySelector('.ch-trend')
   const amount=b.querySelector('.ch-company-balance b'), cell=amount.closest('td')
   return chart && notes && notes.getBoundingClientRect().top>=chart.getBoundingClientRect().bottom &&
    notes.innerText.includes('余额不足典型全天消耗的 50%') && !b.querySelector('.ch-trend') &&
    b.querySelector('.ch-company .ch-balance-notes .ch-today') &&
    amount.innerText==='$1,234,567,890.12' && amount.getClientRects().length===1 &&
    amount.getBoundingClientRect().right<=cell.getBoundingClientRect().right && !a.querySelector('.ch-company-balance span') &&
    document.documentElement.scrollWidth<=innerWidth+1
 })()`)
 await rpc('Emulation.clearDeviceMetricsOverride')
 await evaluate("chRows.querySelector('.ch-company-toggle').click()")
 await wait('desktop breakdown',"chRows.innerText.includes('同期活跃 5 / 9')&&chRows.innerText.includes('上周同期也偏低')")
 await evaluate("document.documentElement.setAttribute('data-theme','dark');document.body.setAttribute('theme-mode','dark')")
 const readCount=()=>log.filter(([path,status])=>path==='/customer-health/report'&&status===200).length
 const beforeRefresh=readCount()
 const beforeStamp=await evaluate("chRows.querySelector('.ch-balance-notes').innerText")
 for(let i=0;i<72&&readCount()===beforeRefresh;i++)await pause(1000)
 await wait('automatic refresh in dark mode retains expanded details',async()=>readCount()>beforeRefresh && beforeStamp!==await evaluate("chRows.querySelector('.ch-balance-notes').innerText") && await evaluate("chRows.querySelector('.ch-company-toggle').getAttribute('aria-expanded')==='true' && chRows.querySelector('.lc-detail') && chRows.querySelector('.ch-company .ch-balance-notes').innerText.includes('余额最早核实') && chRows.querySelector('.ch-balance-low').innerText==='$100.00'"))
 await wait('monthly is directly accessible',"!document.querySelector('#chMonthlyCard,#chEditMonthly-1')&&document.getElementById('chMonthly-1')?.getAttribute('aria-checked')==='false'")
 const toggle=()=>evaluate("document.getElementById('chMonthly-1').click()")
 await toggle()
 await wait('rejected save rolls back with inline error',"document.getElementById('chMonthly-1').getAttribute('aria-checked')==='false'&&chRows.querySelector('[role=alert]')?.textContent==='模拟保存失败'&&chRows.rows[0].querySelector('.ch-balance-low')")
 await toggle()
 const checked="document.getElementById('chMonthly-1')?.getAttribute('aria-checked')==='true'&&document.getElementById('chMonthly-1').getAttribute('aria-disabled')==='false'"
 await wait('monthly company keeps pattern only',checked+"&&chRows.rows[0].querySelector('.ch-company-balance').innerText==='月卡用户'&&!chRows.rows[0].querySelector('.ch-balance-low,.ch-today')&&chRows.querySelectorAll('[data-ch-row]')[1].querySelector('.ch-today')&&chRows.innerText.includes('同期活跃 5 / 9')")
 await evaluate("chRows.querySelector('[data-ch-edit]').click()")
 await wait('rename is independent',checked+"&&!document.querySelector('#chEditMonthly-1')&&document.getElementById('chEditName-1').value==='fixture 1'")
 await evaluate("chRows.querySelector('[data-ch-cancel]').click()")
 await rpc('Page.reload',{ignoreCache:true})
 await wait('monthly setting after new page session',"document.querySelector('#chRows [data-ch-row] .ch-company-balance')?.innerText==='月卡用户'")
 await evaluate("chRows.querySelector('.ch-company-toggle').click()")
 await wait('reopened monthly control',checked)
 await toggle()
 await wait('restored half-day comparison',"document.getElementById('chMonthly-1')?.getAttribute('aria-checked')==='false'&&chRows.rows[0].querySelector('.ch-balance-low')&&chRows.innerText.includes('余额不足典型全天消耗的 50%')")
 assert.deepEqual(cardRequests,[true,true,false])
 partialMoney=true
 await evaluate('chRefresh.click()')
 await wait('incomplete after refresh',"chRows.innerText.includes('今日比较不可判断')&&!chRows.querySelector('.ch-balance-low')&&!chRows.innerText.includes('余额低于今日已用')")
 for(const theme of ['dark','light']){
   for(const [width,collapsed] of [[1440,false],[1440,true],[390,false]])await compareNavigation(width,collapsed,theme)
 }
 assert.deepEqual(errors,[])
}catch(e){
 console.error(e,errors,log.slice(-6))
 try{console.error(await evaluate("document.querySelector('#tab-seedance [role=status]')?.innerText+' '+document.body.innerText.slice(-340)"))}catch{}
 process.exitCode=1
}finally{
 release?.()
 writeFileSync(out,JSON.stringify({passes,log,errors,records,ids,navChecks,cardRequests},null,2),{flag:'wx'})
 await rpc('Browser.close',{},null).catch(()=>{})
 go.stdin.end();server.closeAllConnections();server.close()
}
