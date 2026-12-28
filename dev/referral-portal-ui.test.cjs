'use strict';
const assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm'),path=require('node:path');
class Node{
 constructor(){this.value='';this.hidden=true;this.disabled=false;this.textContent='';this.children=[];this.events={};this.button=null;this.attributes={};}
 append(n){this.children.push(n);if(!this.value)this.value=n.value||'';}
 insertBefore(n,reference){const old=this.children.indexOf(n);if(old>=0)this.children.splice(old,1);const at=this.children.indexOf(reference);this.children.splice(at<0?this.children.length:at,0,n);}
 replaceChildren(){this.children=[];this.value='';}
 addEventListener(k,f){this.events[k]=f;}
 setAttribute(k,v){this.attributes[k]=v;}
 querySelector(){return this.button||=(new Node());}
 reset(){this.value='';}
 emit(k){this.events[k]?.({preventDefault(){}});}
}
const code=fs.readFileSync(path.join(__dirname,'../internal/finance/referral/portal/portal.js'),'utf8');
const flush=async()=>{for(let i=0;i<80;i++)await Promise.resolve();},ok=data=>({ok:true,json:async()=>data});
// "This month" is fixed so the wording does not depend on the day tests run.
let clock='2026-12-27T12:00:00Z';
async function fixture(handler,months=['2026-11'],earningsOnly=false,cookie='__Host-finance-csrf=csrf',me=()=>ok({authenticated:true})){
 const nodes=new Map(),events={},calls=[];
 const el=id=>{if(!nodes.has(id))nodes.set(id,new Node());return nodes.get(id);};
 const fetch=async(url,opt)=>{calls.push({url,opt});if(url.endsWith('/me'))return me();if(url.endsWith('/me/months'))return ok({months:typeof months==='function'?months():months});return handler(url,opt);};
 vm.runInNewContext(code,{document:{body:{dataset:{earningsOnly:String(earningsOnly)}},cookie,getElementById:el,createElement:()=>new Node()},window:{addEventListener:(k,f)=>events[k]=f},location:{replace(){},reload(){}},Date:class extends Date{static now(){return Date.parse(clock);}},URLSearchParams,FormData:class{[Symbol.iterator](){return[][Symbol.iterator]();}},fetch});
 await flush();return{el,events,calls};
}
const find=(n,c)=>n.className===c?n:n.children.map(x=>find(x,c)).find(Boolean);
const card=(f,i=0)=>f.el('customers').children[i];
const amount=(f,c='amount',i=0)=>find(card(f,i),c)?.textContent;
const visibleText=n=>[n.textContent,...n.children.map(visibleText)].join(' ');
const click=(f,p='usage')=>f.el('show-'+p).emit('click');
const businessCalls=f=>f.calls.filter(c=>/\/me\/(usage|earnings|roster|daily)\?/.test(c.url));
const item={ref:'a'.repeat(32),alias:'获准 <客户>',month:'2026-11',basis:'fixed-close',coverage:'月合计',from:'2026-11-01',until:'2026-12-01',usage_micro:'480000000'};
const base={month:'2026-11',view:'b'.repeat(64),next_cursor:'',items:[item],coverage:'仅授权部分'};
(async()=>{
 let response={...base,next_cursor:'c'.repeat(64)};
 const f=await fixture(()=>ok(response));assert.equal(f.el('business').hidden,false);assert.equal(f.el('customers').children.length,0);assert.equal(businessCalls(f).length,0);
 click(f);click(f);await flush();
 assert.equal(businessCalls(f).length,1);assert.equal(find(card(f),'customer-name').textContent,item.alias);assert.equal(amount(f),'¥480.00 人民币');
 assert.equal(card(f).children[0].children.includes(find(card(f),'amount')),true,'amount must be in always-visible summary');
 assert.equal(card(f).open,undefined,'test did not expand the card');assert.match(find(card(f),'customer-status').textContent,/客户消费/);
 assert.equal(f.el('show-usage').attributes['aria-pressed'],'true');
 response={...base,items:[{...item,alias:'第二页'}]};f.el('more').emit('click');await flush();assert.equal(f.el('customers').children.length,2);
 assert.match(f.calls.at(-1).url,/view=/);assert.match(f.calls.at(-1).url,/cursor=/);assert.equal(f.calls.at(-1).opt.method,'GET');
 const months=await fixture(url=>{const m=new URLSearchParams(url.split('?')[1]).get('month');return ok({...base,month:m,items:[m==='2026-12'?december:item]});},['2026-11','2026-12']);
 assert.equal(months.el('month').value,'2026-12');assert.equal(businessCalls(months).length,0);
 click(months);await flush();assert.equal(amount(months),'¥650.00 人民币');
 assert.match(find(card(months),'customer-status').textContent,/客户消费/);assert.match(find(card(months),'as-of').textContent,/更新于.*北京时间/);
 months.el('month').value='2026-11';months.el('month').emit('change');assert.equal(months.el('customers').children.length,0);assert.equal(months.el('more').hidden,true);
 assert.equal(months.el('show-usage').attributes['aria-pressed'],'false');assert.equal(businessCalls(months).length,1,'month change must not query');
 click(months);await flush();assert.equal(amount(months),'¥480.00 人民币');assert(!find(card(months),'as-of'));

 let finish;const late=await fixture(()=>new Promise(resolve=>finish=resolve));click(late);await flush();late.el('month').value='2026-12';late.el('month').emit('change');finish(ok(base));await flush();assert.equal(late.el('customers').children.length,0);
 let denied=false;const revoked=await fixture(()=>denied?{ok:false,status:404,json:async()=>({code:'NOT_FOUND'})}:ok(base));click(revoked);await flush();denied=true;click(revoked);await flush();assert.equal(revoked.el('customers').children.length,0);
 const precise=await fixture(()=>ok({...base,items:[{...item,usage_micro:'9223372036854775807'}]}));click(precise);await flush();assert.equal(amount(precise),'¥9,223,372,036,854.78 人民币');
 for(const [micro,shown]of [['0','¥0.00'],['1','¥0.00'],['4999','¥0.00'],['5000','¥0.01'],['14999','¥0.01'],['15000','¥0.02'],['999999','¥1.00'],['1999999','¥2.00'],['-4999','¥0.00'],['-5000','-¥0.01'],['-15000','-¥0.02'],['-999999','-¥1.00'],['-9223372036854775808','-¥9,223,372,036,854.78']]){
  const source={...item,usage_micro:micro},before=JSON.stringify(source),rounded=await fixture(()=>ok({...base,items:[source]}));click(rounded);await flush();assert.equal(amount(rounded),shown+' 人民币');assert.equal(JSON.stringify(source),before,'display rounding must not mutate source amount');
 }
 for(const micro of ['-0','1e6','01','9223372036854775808']){const bad=await fixture(()=>ok({...base,items:[{...item,usage_micro:micro}]}));click(bad);await flush();assert.equal(bad.el('customers').children.length,0,'invalid amount must not be normalized into a display value');}
 let leaveFinish;const leave=await fixture(()=>new Promise(resolve=>leaveFinish=resolve));click(leave);await flush();leave.events.pagehide();leaveFinish(ok(base));await flush();assert.equal(leave.el('customers').children.length,0);assert.equal(leave.el('signed-in').hidden,true);
 const roster=await fixture(()=>ok({...base,items:[{...item,usage_micro:undefined}]}));click(roster,'roster');await flush();
 assert(!find(card(roster),'amount'));assert(!find(card(roster),'estimate-amount'));assert.equal(businessCalls(roster).length,1);assert.match(businessCalls(roster)[0].url,/\/me\/roster\?/);
 const earnings=await fixture(url=>ok({...base,items:[url.includes('/earnings?')?{...item,usage_micro:undefined,estimate_fen:'8000',estimate_status:'estimate_not_payable'}:item]}));
 click(earnings,'earnings');await flush();assert.equal(amount(earnings,'estimate-amount'),'可分金额 ¥80.00 人民币');
 assert.equal(card(earnings).children[0].children.includes(find(card(earnings),'estimate-amount')),true);assert.match(find(card(earnings),'review-help').textContent,/需要帮助.*合作对接人/);
 const monthlyItem={...item,usage_micro:undefined,estimate_fen:'8000',estimate_status:'estimate_not_payable',monthly:{revenue_micro:'480000000',cost_micro:'160000000',profit_micro:'320000000'}};
 const monthly=await fixture(()=>ok({...base,items:[monthlyItem]}));click(monthly,'earnings');await flush();assert.equal(amount(monthly,'estimate-amount'),'可分金额 ¥80.00 人民币');assert.equal(find(card(monthly),'monthly-grid').children[1].children[1].textContent,'¥160.00');assert(!find(card(monthly),'monthly-rule'));assert.equal(find(card(monthly),'monthly-grid').children[3].children[1].textContent,'66.67%');assert.equal(find(card(monthly),'monthly-grid').children.length,4);assert.doesNotMatch(visibleText(card(monthly)).replace('毛利率 66.67%',''),/%|比例|分摊|预计成本|公司/,'how an amount was calculated must not be shown');
 assert.doesNotMatch(visibleText(card(monthly)),/来源归集|水位|非应付|公司调整|不代表|演示/);assert.equal(monthly.el('coverage').textContent,'','never render raw backend coverage');
 const tinyMismatch={...monthlyItem,monthly:{...monthlyItem.monthly,profit_micro:'319999999'}},tiny=await fixture(()=>ok({...base,items:[tinyMismatch]}));click(tiny,'earnings');await flush();assert.equal(tiny.el('customers').children.length,0,'hidden sub-cent mismatch must still be rejected');
 const pendingItem={...monthlyItem,estimate_fen:undefined,monthly:{...monthlyItem.monthly,cost_micro:null,profit_micro:null}};
 const pending=await fixture(()=>ok({...base,items:[pendingItem]}));click(pending,'earnings');await flush();assert.equal(amount(pending,'estimate-amount'),'可分金额 统计中');assert.equal(find(card(pending),'monthly-grid').children[1].children[1].textContent,'统计中');
 for(const change of [x=>x.monthly.profit_micro='1',x=>x.estimate_fen='-1',x=>x.monthly.cost_micro=null,x=>x.monthly.rate_bps='2500',x=>x.monthly.method='profit',x=>x.monthly.cost_status='estimated',x=>x.monthly.revenue_micro='4e8']){const x={...monthlyItem,monthly:{...monthlyItem.monthly}};change(x);const invalid=await fixture(()=>ok({...base,items:[x]}));click(invalid,'earnings');await flush();assert.equal(invalid.el('customers').children.length,0,'monthly invalid money must clear whole view');}
 const revenuePending={...pendingItem,estimate_fen:'3840',monthly:{...pendingItem.monthly}};const revenue=await fixture(()=>ok({...base,items:[revenuePending]}));click(revenue,'earnings');await flush();assert.equal(amount(revenue,'estimate-amount'),'可分金额 ¥38.40 人民币');
 const notGranted=await fixture(()=>ok({...base,items:[monthlyItem]}));click(notGranted,'usage');await flush();assert.equal(notGranted.el('customers').children.length,0,'usage must not acquire monthly financial disclosure');
 assert.match(find(card(earnings),'customer-status').textContent,/可分金额/);assert(!find(card(earnings),'amount'));
 click(earnings,'usage');assert.equal(earnings.el('customers').children.length,0);await flush();assert.equal(amount(earnings),'¥480.00 人民币');assert(!find(card(earnings),'estimate-amount'));
 const zero=await fixture(()=>ok({...base,items:[{...item,usage_micro:undefined,estimate_fen:'0',estimate_status:'estimate_not_payable'}]}));click(zero,'earnings');await flush();assert.match(amount(zero,'estimate-amount'),/¥0\.00/);
 const invalid=await fixture(()=>ok({...base,items:[{...item,usage_micro:undefined,estimate_fen:'8000',estimate_status:'confirmed'}]}));click(invalid,'earnings');await flush();assert.equal(invalid.el('customers').children.length,0);
 for(const stamp of ['',undefined,'1','1e9','253402300800']){
  const bad=await fixture(()=>ok({...base,month:'2026-12',items:[{...december,as_of:stamp}]}),['2026-12']);click(bad);await flush();assert.equal(bad.el('customers').children.length,0);assert.match(bad.el('state').textContent,/加载未完成，请刷新页面/);
 }
 const empty=await fixture(()=>ok({...base,items:[]}));click(empty,'earnings');await flush();assert.equal(businessCalls(empty).length,1);assert.equal(empty.el('customers').children.length,0);assert.match(empty.el('state').textContent,/暂无可查看的数据/);
 const none=await fixture(()=>{throw Error('unexpected query');},[]);for(const p of ['roster','usage','earnings']){assert.equal(none.el('show-'+p).disabled,true);click(none,p);}await flush();assert.equal(businessCalls(none).length,0);
 const net=await fixture(()=>{throw Error('网络中断');});click(net);await flush();assert.equal(net.el('customers').children.length,0);assert.match(net.el('state').textContent,/暂时无法连接/);
 for(const status of [401,403]){const x=await fixture(()=>({ok:false,status,json:async()=>({code:status===401?'AUTH_REQUIRED':'DENIED'})}));click(x);await flush();assert.equal(x.el('signed-in').hidden,true);assert.equal(x.el('month').children.length,0);}
 for(const kind of ['roster','usage','earnings']){const extra=await fixture(()=>ok({...base,items:[{...item,estimate_fen:'8000',estimate_status:'estimate_not_payable'}]}));click(extra,kind);await flush();assert.equal(extra.el('customers').children.length,0,'mixed purpose payload rejected');}
 const dailyItem={...item,usage_micro:undefined,basis:'current-calculation',as_of:'1798100000',daily_cost_basis:'after_company_adjustments',days:[{day:'2026-11-01',revenue_micro:'1100000',cost_micro:null,revenue_status:'known',cost_status:'pending'},{day:'2026-11-02',revenue_micro:'2500000',cost_micro:'750002',revenue_status:'known',cost_status:'allocated'}]};
 const day=await fixture(()=>ok({...base,items:[dailyItem]}));assert.equal(businessCalls(day).length,0);click(day,'daily');await flush();assert.equal(businessCalls(day).length,1);assert.match(businessCalls(day)[0].url,/limit=5/);assert.match(find(card(day),'daily-count').textContent,/2 天/);
 const table=find(card(day),'daily-table');assert.equal(table.children.length,3);assert.equal(table.children[1].children[1].textContent,'¥1.10');assert.equal(table.children[1].children[2].textContent,'统计中');assert.equal(table.children[2].children[2].textContent,'¥0.75');assert(!find(card(day),'amount'));assert(!find(card(day),'daily-basis'));
 for(const kind of ['usage','roster','earnings']){const leak=await fixture(()=>ok({...base,items:[{...item,days:dailyItem.days,daily_cost_basis:dailyItem.daily_cost_basis}]}));click(leak,kind);await flush();assert.equal(leak.el('customers').children.length,0);}
 for(const change of [r=>{r.days[0].cost_micro='0';},r=>{r.days[0].day='2026-11-31';},r=>{r.days.push({...r.days[0]});},r=>{r.days[0].revenue_micro='9223372036854775808';},r=>{r.days[0].cost_status='actual';},r=>{r.days=[];}]){const badItem={...dailyItem,days:dailyItem.days.map(x=>({...x}))};change(badItem);const bad=await fixture(()=>ok({...base,items:[badItem]}));click(bad,'daily');await flush();assert.equal(bad.el('customers').children.length,0,'invalid daily clears all amounts');}
 // Latest user-approved monthly presentation: one earnings view, automatic
 // authorized load, and a full pinned-view total. Legacy presentation above
 // retains its explicit per-purpose behavior; this is not broader permission.
 const auto=await fixture(()=>ok({...base,items:[monthlyItem]}),['2026-11'],true);
 assert.equal(businessCalls(auto).length,1);assert.match(businessCalls(auto)[0].url,/\/earnings\?.*limit=100/);assert.equal(amount(auto,'estimate-amount'),'可分金额 ¥80.00 人民币');assert.equal(auto.el('earnings-total').textContent,'¥80.00');assert.equal(auto.el('earnings-summary').hidden,false);
 const second={...monthlyItem,ref:'d'.repeat(32),alias:'第二家',estimate_fen:'5000',monthly:{...monthlyItem.monthly,revenue_micro:'300000000',cost_micro:'100000000',profit_micro:'200000000'}};
 const pages=await fixture(url=>ok(url.includes('cursor=')?{...base,items:[second]}:{...base,next_cursor:'c'.repeat(64),items:[monthlyItem]}),['2026-11'],true);
 assert.equal(businessCalls(pages).length,2);assert.match(businessCalls(pages)[1].url,/view=bbbb.*cursor=cccc/);assert.equal(pages.el('customers').children.length,2);assert.equal(pages.el('earnings-total').textContent,'¥130.00');assert.equal(pages.el('more').hidden,true);
 for(const corrupt of ['denied','other-view','duplicate','cursor-loop']){
  const broken=await fixture(url=>url.includes('cursor=')?(corrupt==='denied'?{ok:false,status:404,json:async()=>({code:'NOT_FOUND'})}:ok({...base,view:corrupt==='other-view'?'f'.repeat(64):base.view,next_cursor:corrupt==='cursor-loop'?'c'.repeat(64):'',items:[corrupt==='duplicate'?monthlyItem:second]})):ok({...base,next_cursor:'c'.repeat(64),items:[monthlyItem]}),['2026-11'],true);
  assert.equal(broken.el('customers').children.length,0,'incomplete/corrupt view must not show partial earnings');assert.equal(broken.el('earnings-summary').hidden,true);assert.equal(broken.el('earnings-total').textContent,'—');
 }
 const pendingTotal=await fixture(()=>ok({...base,items:[monthlyItem,{...pendingItem,ref:'e'.repeat(32)}]}),['2026-11'],true);
 assert.equal(pendingTotal.el('earnings-total').textContent,'¥80.00');assert.equal(pendingTotal.el('earnings-customer-count').textContent,'共 2 家客户，已统计 1 家');assert.equal(pendingTotal.el('earnings-label').textContent,'可分金额合计 · 已出账');
 const openItem={...monthlyItem,basis:'current-calculation',as_of:'1798284544',month:'2026-12',from:'2026-12-01',until:'2027-01-01'},running=await fixture(()=>ok({...base,month:'2026-12',items:[openItem]}),['2026-12'],true);assert.equal(running.el('earnings-total').textContent,'¥80.00');assert.match(running.el('earnings-total-note').textContent,/2026-12 · 人民币 · 更新于 2026\/12\/26/);assert.match(find(card(running),'customer-status').textContent,/本月累计/);assert.match(find(card(running),'as-of').textContent,/更新于 2026\/12\/26/);assert.equal(running.el('earnings-label').textContent,'本月累计可分金额');assert.doesNotMatch(auto.el('earnings-total-note').textContent,/更新于/);
 {clock='2027-01-02T00:00:00Z';const past=await fixture(()=>ok({...base,month:'2026-12',items:[openItem]}),['2026-12'],true);assert.equal(past.el('earnings-label').textContent,'可分金额合计 · 账单生成中');assert.match(find(card(past),'customer-status').textContent,/账单生成中/);clock='2026-12-27T12:00:00Z';};
 const allPending=await fixture(()=>ok({...base,items:[pendingItem]}),['2026-11'],true);assert.equal(allPending.el('earnings-total').textContent,'统计中');
 const emptyTotal=await fixture(()=>ok({...base,items:[]}),['2026-11'],true);assert.equal(emptyTotal.el('earnings-total').textContent,'—');assert.match(emptyTotal.el('earnings-total-note').textContent,/暂无数据/);
 const maxFen={...item,usage_micro:undefined,estimate_fen:'9223372036854775807',estimate_status:'estimate_not_payable'};
 const bigTotal=await fixture(()=>ok({...base,items:[maxFen,{...maxFen,ref:'e'.repeat(32)}]}),['2026-11'],true);assert.equal(bigTotal.el('earnings-total').textContent,'¥184,467,440,737,095,516.14');
 for(const bad of [{...base,view:'bad',items:[monthlyItem]},{...base,next_cursor:'bad',items:[monthlyItem]},{...base,items:[{...monthlyItem,ref:''}]}]){const rejected=await fixture(()=>ok(bad),['2026-11'],true);assert.equal(rejected.el('earnings-summary').hidden,true);assert.equal(rejected.el('customers').children.length,0);}
 let resolveOld;const switching=await fixture(url=>new URLSearchParams(url.split('?')[1]).get('month')==='2026-12'?new Promise(resolve=>resolveOld=resolve):ok({...base,items:[monthlyItem]}),['2026-11','2026-12'],true);
 switching.el('month').value='2026-11';switching.el('month').emit('change');await flush();assert.equal(switching.el('earnings-total').textContent,'¥80.00');resolveOld(ok({...base,month:'2026-12',items:[]}));await flush();assert.equal(switching.el('earnings-total').textContent,'¥80.00','old month response replaced new total');
 auto.events.pagehide();assert.equal(auto.el('earnings-summary').hidden,true);assert.equal(auto.el('earnings-total').textContent,'—');
 // Refreshing reads the month list again and keeps the chosen month when it can.
 {let months=['2026-11','2026-12'];
  const f=await fixture(url=>{const month=new URL('https://x'+url).searchParams.get('month');return ok({month,view:'a'.repeat(64),next_cursor:'',items:[]});},()=>months,true);
  const refresh=async()=>{f.el('show-earnings').emit('click');await flush();},asked=()=>f.calls.at(-1).url;
  assert.match(asked(),/month=2026-12/);f.el('month').value='2026-11';f.el('month').emit('change');await flush();
  await refresh();assert.equal(f.calls.filter(c=>c.url.endsWith('/months')).length,2);assert.match(asked(),/month=2026-11/);
  months=['2026-12'];await refresh();assert.match(asked(),/month=2026-12/);assert.match(f.el('state').textContent,/已为您显示最新月份/);
  months=[];await refresh();assert.equal(f.el('unavailable').hidden,false);assert.equal(f.el('business').hidden,true);
  months=['2026-12'];f.el('retry').emit('click');await flush();assert.equal(f.el('unavailable').hidden,true);assert.equal(f.el('business').hidden,false);assert.match(asked(),/month=2026-12/);}
 // An outage hides the amounts and offers a retry; only a refused session asks
 // for a new sign-in. The same holds when the page is opened during an outage.
 for(const down of [()=>({ok:false,status:503,json:async()=>({code:'UNAVAILABLE'})}),()=>({ok:false,status:502,json:async()=>{throw Error('html');}}),()=>{throw Error('network');}])for(const opened of [true,false]){
  const up=()=>ok({authenticated:true});let reply=opened?up:down;
  const f=await fixture(()=>ok({...base,items:[monthlyItem]}),['2026-11'],true,undefined,()=>reply());
  if(opened){assert.equal(f.el('earnings-total').textContent,'¥80.00');reply=down;click(f,'earnings');await flush();}
  assert.equal(f.el('signed-out').hidden,true);assert.equal(f.el('signed-in').hidden,false);assert.equal(f.el('unavailable').hidden,false);assert.equal(f.el('retry').disabled,false);assert.equal(f.el('business').hidden,true);
  assert.equal(f.el('earnings-total').textContent,'—');assert.equal(f.el('customers').children.length,0);assert.match(f.el('unavailable-title').textContent,/暂时无法连接/);assert.match(f.el('state').textContent,/暂时无法连接/);
  reply=up;f.el('retry').emit('click');await flush();assert.equal(f.el('earnings-total').textContent,'¥80.00');assert.equal(f.el('unavailable').hidden,true);assert.equal(f.el('account-bar').hidden,false);
  reply=()=>({ok:false,status:401,json:async()=>({code:'AUTH_REQUIRED'})});click(f,'earnings');await flush();assert.equal(f.el('signed-out').hidden,false);assert.equal(f.el('signed-in').hidden,true);assert.equal(f.el('customers').children.length,0);}
 // A wrong current password keeps the page signed in and says so.
 for(const [code,status,stays]of [['PASSWORD_WRONG',400,true],['AUTH_REQUIRED',401,false]]){
  const f=await fixture(url=>url.endsWith('/auth/password')?{ok:false,status,json:async()=>({code})}:ok({month:'2026-11',view:'a'.repeat(64),next_cursor:'',items:[]}),['2026-11'],true);
  f.el('password').emit('submit');await flush();assert.equal(f.el('signed-in').hidden,!stays);
  if(stays)assert.match(f.el('password-note').textContent,/当前密码不正确.*仍在登录状态/);}
 // A refused sign-in says what to correct.
 {const f=await fixture(()=>({ok:false,status:401,json:async()=>({code:'AUTH_REQUIRED'})}),['2026-11'],true);f.el('login').emit('submit');await flush();assert.match(f.el('state').textContent,/账号或密码不正确/);}
 // An expired page token is renewed before signing in.
 {const f=await fixture(()=>ok({}),['2026-11'],true,'');f.el('login').emit('submit');await flush();const at=f.calls.findIndex(c=>c.url.endsWith('/auth/login'));assert.equal(f.calls[at-1].url,'/');}
 // Quarter, year and running totals on the formal page.
 const tm=(month,v={})=>({month,basis:'fixed-close',as_of:'',revenue_micro:'500000000',cost_micro:'100000000',profit_micro:'400000000',estimate_fen:'10000',customers:2,pending:0,...v});
 const flat=n=>(n.textContent||'')+n.children.map(flat).join('');
 let totals=[tm('2027-01',{basis:'current-calculation',as_of:'1798900000',estimate_fen:'333'}),tm('2026-12',{estimate_fen:'777'}),tm('2026-10',{estimate_fen:'1',pending:1})];
 clock='2027-01-15T00:00:00Z';const pv=await fixture(async url=>url.endsWith('/me/totals')?ok({months:totals}):ok({month:new URLSearchParams(url.split('?')[1]).get('month'),view:'a'.repeat(64),next_cursor:'',items:[]}),['2027-01','2026-12','2026-10'],true);
 const pick=async(id,v)=>{pv.el(id).value=v;pv.el(id).emit('change');await flush();};
 await pick('unit','all');assert.equal(pv.el('month-field').hidden,true);assert.equal(pv.el('period-field').hidden,true);assert.equal(pv.el('earnings-total').textContent,'¥11.11');assert.match(pv.el('earnings-label').textContent,/含本月累计/);
 assert.match(pv.el('earnings-total-note').textContent,/累计（2026-10 至 2027-01）.*已出账 ¥7\.78 \+ 本月累计 ¥3\.33.*2026-10 部分客户统计中.*包含 2026-10、2026-12、2027-01.*更新于/);assert.equal(pv.el('customers').children.length,4);assert.match(flat(pv.el('customers').children[0]),/合计可分金额 ¥11\.11.*消费¥1,500\.00成本¥300\.00毛利¥1,200\.00毛利率80\.00%/);
 await pick('unit','quarter');assert.equal(pv.el('period').value,'2027-Q1');assert.equal(pv.el('earnings-total').textContent,'¥3.33');await pick('period','2026-Q4');assert.equal(pv.el('earnings-total').textContent,'¥7.78');assert.equal(pv.el('earnings-customer-count').textContent,'2 个月');
 pv.el('show-earnings').emit('click');await flush();assert.equal(pv.el('period').value,'2026-Q4','refreshing keeps the period');assert.equal(pv.el('earnings-total').textContent,'¥7.78');
 const link=pv.el('customers').children[1].children.at(-1);assert.equal(link.textContent,'查看客户明细');link.emit('click');await flush();assert.equal(pv.el('unit').value,'month');assert.equal(pv.el('month').value,'2026-12');assert.match(pv.calls.at(-1).url,/earnings\?month=2026-12/);
 for(const bad of [{profit_micro:'1'},{estimate_fen:'-1'},{pending:3},{month:'2026-13'}]){totals=[tm('2026-12',bad)];await pick('unit','year');assert.equal(pv.el('earnings-summary').hidden,true);assert.match(pv.el('state').textContent,/加载未完成，请刷新页面/);}
 totals=[tm('2026-12',{pending:2,cost_micro:null,profit_micro:null,estimate_fen:'0'})];await pick('unit','all');assert.equal(pv.el('earnings-total').textContent,'统计中');
 // Without a rule the share is simply absent: no amount, no label, no reason.
 {const plain={...monthlyItem,estimate_fen:undefined,amounts_only:true},all=f=>flat(f.el('customers'));
  const only=await fixture(()=>ok({...base,items:[plain]}),['2026-11'],true);assert.equal(only.el('earnings-summary').hidden,true);assert.match(all(only),/消费.*成本.*毛利.*毛利率/);assert.doesNotMatch(all(only)+only.el('state').textContent,/可分金额|待定|统计中|规则/);assert.equal(only.el('state').textContent,'数据已加载。');
  for(const bad of [{...plain,estimate_fen:'0'},{...plain,amounts_only:'yes'},{...plain,monthly:undefined}]){const f=await fixture(()=>ok({...base,items:[bad]}),['2026-11'],true);assert.equal(f.el('customers').children.length,0);assert.match(f.el('state').textContent,/加载未完成/);}
  const none={amounts_only:true,estimate_fen:'0'};totals=[tm('2026-12',none),tm('2026-11',none)];await pick('unit','all');assert.equal(pv.el('earnings-summary').hidden,true);assert.equal(pv.el('customers').children.length,3);assert.doesNotMatch(all(pv),/可分金额|待定|统计中/);assert.match(all(pv),/合计.*消费¥1,000\.00/);
  totals=[tm('2026-12',none),tm('2026-11')];await pick('unit','all');assert.equal(pv.el('earnings-summary').hidden,false);assert.equal(pv.el('earnings-total').textContent,'¥100.00');assert.match(pv.el('earnings-total-note').textContent,/包含 2026-11/);assert.equal(pv.el('earnings-customer-count').textContent,'1 个月');
  totals=[tm('2026-12',{amounts_only:true,estimate_fen:'5'})];await pick('unit','all');assert.match(pv.el('state').textContent,/加载未完成/);}
 console.log(JSON.stringify({ok:true,scenarios:['legacy explicit purpose reads unchanged','monthly earnings-only auto load and month switch','full authorized pinned-view total across pages','sum exact displayed fen with BigInt','pending and empty never false zero','page failure/mixed version/duplicate/repeated cursor clears total','late month reply and page exit clear','two-decimal display and original financial validation','original isolation, withdrawal, field and daily regressions']}));
})().catch(e=>{console.error(e);process.exitCode=1;});
const december={...item,month:'2026-12',basis:'current-calculation',from:'2026-12-01',until:'2027-01-01',usage_micro:'650000000',as_of:'1798100000'};
