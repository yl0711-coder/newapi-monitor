'use strict';
// Runs the agency page script against a small DOM stand-in. No network.
const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const read=n=>fs.readFileSync(path.join(__dirname,'../monitor',n),'utf8'),code=read('referral_management.js'),html=read('referral_management.html');
class Node{
 constructor(tag='div'){this.tag=tag;this.value='';this.hidden=false;this.disabled=false;this.className='';this.children=[];this.events={};this.dataset={};this.style={};this.attributes={};this._text='';}
 get textContent(){return this._text+this.children.map(c=>c.textContent).join('');}
 set textContent(v){this._text=String(v);this.children=[];}
 append(...n){this.children.push(...n);}
 replaceChildren(...n){this._text='';this.children=n;}
 get lastElementChild(){return this.children.at(-1);}
 addEventListener(k,f){this.events[k]=f;}
 setAttribute(k,v){this.attributes[k]=v;}removeAttribute(k){delete this.attributes[k];}
 focus(){}contains(){return false;}remove(){}
 walk(){return this.children.flatMap(c=>[c,...c.walk()]);}
 querySelectorAll(){return this.walk().filter(n=>n.tag==='button');}
 emit(k,e={}){return this.events[k]?.({preventDefault(){},...e});}
}
const secret='synthetic-original-password',flush=async()=>{for(let i=0;i<60;i++)await Promise.resolve();};
const agency='a'.repeat(32),base={state:'shown',version:'1',close_sequence:'2',latest_sequence:'2',kind:'first',revenue_micro:'500000000',cost_micro:null,profit_micro:null,method:'profit',rate_bps:'2500',recorded_at:'1798100000',estimate_fen:'5000',customers:2,pending:1};
const listOf=(earnings,extra={})=>({currency:'CNY',agencies:[{id:agency,name:'华东代理',enabled:true,logins:'partner-east',newapi_account:'',method:'profit',rate_bps:'2500',revision:'3',agency_revision:'4',login_state:'s1',earnings}],groups:[],customers:[{group_id:'11',directory_epoch:'d',agency_id:agency,name:'甲公司',revenue_micro:'300000000',cost_micro:'100000000',profit_micro:'200000000'}],directory_epoch:'d',can_manage:true,can_grant:true,automatic:{enabled:true,checked_at:'1798100000',problem:''},...extra});
const detailOf=(earnings,extra={})=>({...earnings,problem:'',events:[{action:'earnings.recalculate',reason:'按当前比例和客户关联重新计算',at:'1798100000'}],items:[{group_id:'11',name:'甲公司',revenue_micro:'300000000',cost_micro:'100000000',profit_micro:'200000000',estimate_fen:'5000',cost_status:'confirmed'},{group_id:'12',name:'乙公司',revenue_micro:'200000000',cost_micro:null,profit_micro:null,estimate_fen:null,cost_status:'pending'}],...extra});
const linked=listOf(base);linked.agencies.push({...linked.agencies[0],id:'c'.repeat(32),name:'另一代理',logins:''});linked.groups=[{group_id:'11',directory_epoch:'d',agency_id:agency,revision:'6'},{group_id:'18',directory_epoch:'d',agency_id:'c'.repeat(32),revision:'1'}];
async function fixture({list=listOf(base),accountsReply,detail=detailOf(base),accounts=[],history,post=()=>({status:201,body:{resource_id:'x'}}),confirm=true}={}){
 const nodes=new Map(),calls=[],body=new Node('body');
 for(const id of html.matchAll(/ id="([^"]+)"([^>]*)/g)){const n=new Node();n.hidden=/ hidden/.test(id[2]);nodes.set(id[1],n);}
 const form=nodes.get('partner-form');form.elements={};for(const n of ['name','login','password','method','percent'])form.elements[n]=new Node('input');form.reset=()=>{for(const n of Object.values(form.elements))n.value='';};
 for(const id of html.matchAll(/<button[^>]* id="([^"]+)"/g))nodes.get(id[1]).tag='button';
 const buttons=[...html.slice(html.indexOf('id="partner-detail"')).matchAll(/<button[^>]* id="([^"]+)"/g)].map(m=>nodes.get(m[1]));
 nodes.get('partner-detail').querySelectorAll=()=>[...buttons,...nodes.get('partner-account-rows').walk().filter(n=>n.tag==='button')];
 const fetch=async(url,opt)=>{const sent=opt.body?JSON.parse(opt.body):null;calls.push({url,method:opt.method,body:sent,headers:opt.headers});
  const reply=v=>({ok:v.status<400,status:v.status,json:async()=>v.body}),month=new URLSearchParams(url.split('?')[1]).get('month');
  if(opt.method==='POST')return reply(post(url,sent));
  if(url.endsWith('/management/months'))return reply({status:200,body:history});
  if(url.includes('/earnings?'))return reply({status:200,body:{...(typeof detail==='function'?detail():detail),month}});
  if(url==='/usage/groups')return reply({status:200,body:{groups:[{id:11,name:'甲公司'},{id:17,name:'示例客户'},{id:18,name:'别家客户'}]}});
  if(url.includes('/accounts?')&&accountsReply)return accountsReply(url,reply);
  if(url.includes('/accounts?'))return reply({status:200,body:{items:accounts}});
  return reply({status:200,body:{...(typeof list==='function'?list():list),month}});};
 const window={addEventListener(){},confirm:()=>confirm,monitorNavigate(){}};let uuid=0;
 const document={documentElement:{dataset:{referralEnabled:'true'}},body,cookie:'__Host-monitor_referral_csrf=csrf',activeElement:new Node(),getElementById:id=>nodes.get(id)||null,createElement:t=>new Node(t),querySelectorAll:()=>[],addEventListener(){}};
 const context=vm.createContext({window,document,fetch,crypto:{randomUUID:()=>'key-'+(++uuid)},setTimeout:f=>f(),URLSearchParams,TextEncoder});
 vm.runInContext('const IS_ROOT=true;',context);vm.runInContext(code,context);
 const f={el:id=>nodes.get(id),calls,window,form,posts:()=>calls.filter(c=>c.method==='POST'),text:id=>nodes.get(id).textContent,button:(id,label)=>nodes.get(id).walk().find(n=>n.tag==='button'&&n.textContent===label)};
 await window.MonitorAgency.activate();await flush();
 f.open=async()=>{f.button('partner-rows','详情').emit('click');await flush();};
 return f;
}
(async()=>{
 let f=await fixture();
 assert.match(f.text('partner-rows'),/华东代理.*partner-east.*毛利分账 25%.*¥500\.00.*待确认.*待确认.*—.*¥50\.00（另 1 家待确认）/);
 assert.match(f.text('partner-automatic'),/上次检查.*正常/);assert.equal(f.text('partner-income'),'¥500.00');assert.equal(f.text('partner-share'),'¥50.00');assert.match(f.text('partner-share-note'),/1 家待确认未计入/);
 await f.open();
 assert.equal(f.el('partner-detail').hidden,false);
 assert.match(f.text('partner-detail-rows'),/甲公司¥300\.00¥100\.00¥200\.0066\.67%¥50\.00乙公司¥200\.00待确认待确认—待确认合计¥500\.00待确认待确认—¥50\.00/);
 assert.match(f.text('partner-earnings-note'),/Finance 正在显示本月.*毛利分账 25%.*第 1 版.*定稿第 2 版/);
 assert.match(f.text('partner-event-rows'),/重新计算/);assert.equal(f.el('partner-accounts').hidden,false);

 // Recalculation asks first and sends the version on screen.
 f.el('partner-recalculate').emit('click');await flush();
 assert.deepEqual(f.posts().at(-1).body.expected_version,'1');assert.match(f.posts().at(-1).url,/\/earnings\/recalculate$/);
 assert(f.posts().at(-1).headers['Idempotency-Key']&&f.posts().at(-1).headers['X-Referral-CSRF']==='csrf');
 f=await fixture({confirm:false});await f.open();f.el('partner-recalculate').emit('click');await flush();assert.equal(f.posts().length,0,'cancelled confirmation must not write');

 f=await fixture();await f.open();f.el('partner-pause').emit('click');await flush();assert.match(f.posts()[0].url,/\/earnings\/pause$/);
 const paused={...base,state:'paused'};f=await fixture({list:listOf(paused),detail:detailOf(paused)});assert.match(f.text('partner-rows'),/已暂停显示/);await f.open();assert.equal(f.text('partner-pause'),'恢复显示');f.el('partner-pause').emit('click');await flush();assert.match(f.posts()[0].url,/\/earnings\/resume$/);

 // Refused recalculation keeps the current amounts and explains why.
 f=await fixture({post:()=>({status:409,body:{code:'OVERLAP',error:'有客户账号本月已计入另一个代理商'}})});await f.open();f.el('partner-recalculate').emit('click');await flush();
 assert.match(f.text('partner-earnings-note'),/另一个代理商/);assert.match(f.text('partner-detail-rows'),/¥50\.00/);assert.equal(f.el('partner-recalculate').disabled,false);

 // Open month: no generated amount, no button, never a false zero.
 const open={...base,state:'not_closed',version:'0',close_sequence:'0',latest_sequence:'0',estimate_fen:null,customers:0,pending:0};
 f=await fixture({list:listOf(open),detail:detailOf(open,{items:[],events:[]})});assert.match(f.text('partner-rows'),/对账未定稿/);await f.open();
 assert.equal(f.el('partner-recalculate').hidden,true);assert.equal(f.el('partner-pause').hidden,true);assert.match(f.text('partner-earnings-note'),/本月还没定稿/);
 const unread=listOf(open);Object.assign(unread.customers[0],{revenue_micro:null,cost_micro:null,profit_micro:null});f=await fixture({list:unread,detail:detailOf(open,{items:[],events:[]})});assert.match(f.text('partner-rows'),/待更新待更新待更新—对账未定稿/);assert.equal(f.text('partner-income'),'待更新');
 const running={...open,state:'provisional',recorded_at:'1798284544',estimate_fen:'5000',customers:2,pending:1};f=await fixture({list:listOf(running),detail:detailOf(running,{events:[]})});assert.match(f.text('partner-rows'),/¥50\.00（未定稿，另 1 家待确认）/);await f.open();
 assert.match(f.text('partner-detail-rows'),/甲公司¥300\.00¥100\.00¥200\.0066\.67%¥50\.00乙公司¥200\.00待确认/);assert.match(f.text('partner-earnings-note'),/还没定稿.*正在显示截至.*自动换成正式金额.*毛利分账 25%/);assert.doesNotMatch(f.text('partner-earnings-note'),/第 0 版/);assert.equal(f.el('partner-recalculate').hidden,true);assert.equal(f.el('partner-pause').hidden,true);
 const missing={...open,state:'not_generated',latest_sequence:'2'};f=await fixture({list:listOf(missing),detail:detailOf(missing,{items:[],events:[],problem:'OVERLAP'})});await f.open();assert.equal(f.text('partner-recalculate'),'生成本月金额');f.el('partner-recalculate').emit('click');await flush();assert.equal(f.posts().length,1);assert.match(f.text('partner-earnings-note'),/另一个代理商/);
 f=await fixture({list:listOf(missing),detail:detailOf(missing,{items:[],events:[]}),confirm:false});await f.open();f.el('partner-recalculate').emit('click');await flush();assert.equal(f.posts().length,0,'the first manual result needs a confirmation');
 const all={...base,estimate_fen:null,customers:1,pending:1};f=await fixture({list:listOf(all)});assert.match(f.text('partner-rows'),/待确认/);assert.doesNotMatch(f.text('partner-rows'),/¥0\.00/);
 f=await fixture({list:listOf(base,{automatic:{enabled:false,checked_at:'0',problem:''}})});assert.match(f.text('partner-automatic'),/未启动/);
 f=await fixture({list:listOf(base,{automatic:{enabled:true,checked_at:'1798100000',problem:'RECON_UNAVAILABLE'}})});assert.match(f.text('partner-automatic'),/连不上对账程序/);

 // Every visit reads the amounts again and says when they were calculated.
 let latest=listOf(running),broken=false;f=await fixture({list:()=>{if(broken)throw Error('offline');return latest;}});
 const reads=()=>f.calls.filter(c=>c.url.includes('/agencies?')).length,first=f.text('partner-automatic');assert.match(first,/^未定稿金额更新于 .+ · 自动收益：上次检查 .+正常$/);
 f.window.MonitorAgency.deactivate();latest=listOf({...running,recorded_at:'1798288144',estimate_fen:'6000'});let n=reads(),visit=f.window.MonitorAgency.activate();
 assert.equal(f.text('partner-automatic'),'正在读取最新金额…');await visit;await flush();assert.equal(reads(),n+1);assert.match(f.text('partner-rows'),/¥60\.00/);assert.notEqual(f.text('partner-automatic'),first);
 n=reads();f.window.MonitorAgency.mount();await flush();assert.equal(reads(),n,'the customer page reuses what is loaded');
 broken=true;await f.window.MonitorAgency.activate();await flush();assert.equal(f.text('partner-automatic'),'');assert.doesNotMatch(f.text('partner-rows'),/¥/);assert.equal(f.el('partner-message').hidden,false);
 broken=false;await f.window.MonitorAgency.activate();await flush();assert.match(f.text('partner-rows'),/¥60\.00/);assert.equal(f.el('partner-message').hidden,true);
 const two=listOf({...running,recorded_at:'1798288144'});two.agencies.push({...two.agencies[0],id:'d'.repeat(32),earnings:{...running,recorded_at:'1798284544'}});f=await fixture({list:two});assert.equal(f.text('partner-automatic'),first,'the oldest amount counts');
 f=await fixture();assert.match(f.text('partner-automatic'),/^金额已定稿 · /);f=await fixture({list:listOf(open)});assert.match(f.text('partner-automatic'),/^自动收益/);

 // Quarter, year and running totals add the months as each one shows them.
 const row=(month,v={})=>({...base,month,pending:0,cost_micro:'100000000',profit_micro:'400000000',estimate_fen:'10000',...v}),not=(month,state)=>row(month,{state,version:'0',revenue_micro:null,cost_micro:null,profit_micro:null,estimate_fen:'',customers:0});
 const history={currency:'CNY',months:['2027-01','2026-12','2026-11','2026-10'],agencies:{[agency]:[row('2027-01',{state:'provisional',version:'0',estimate_fen:'333'}),row('2026-12',{estimate_fen:'777'}),not('2026-11','not_generated'),row('2026-10',{state:'paused',estimate_fen:'1'})]}};
 const choose=async(f,id,value)=>{f.el(id).value=value;f.el(id).emit('change');await flush();};
 f=await fixture({history});f.el('partner-month').value='2026-12';await choose(f,'partner-unit','quarter');
 assert.equal(f.el('partner-month').hidden,true);assert.equal(f.el('partner-period').hidden,false);assert.equal(f.el('partner-period').value,'2026-Q4');assert.match(f.text('partner-period'),/2027 年第 1 季度2026 年第 4 季度/);
 assert.match(f.text('partner-rows'),/¥1,000\.00¥200\.00¥800\.0080\.00%¥7\.78缺 2026-11，未计入/);assert.equal(f.text('partner-share'),'¥7.78');assert.match(f.text('partner-share-note'),/1 位代理商缺月份/);assert.match(f.text('partner-income-period'),/2026 年第 4 季度/);
 await choose(f,'partner-unit','all');assert.equal(f.el('partner-period').hidden,true);assert.match(f.text('partner-income-period'),/累计（2026-10 至 2027-01）/);assert.equal(f.text('partner-share'),'¥11.11');assert.match(f.text('partner-rows'),/¥11\.11已定稿 ¥7\.78 \+ 未定稿 ¥3\.33缺 2026-11/);
 const before=f.calls.length;await f.open();assert(!f.calls.slice(before).some(c=>c.url.includes('/earnings?')),'a period has no single month to act on');
 assert.match(f.text('partner-detail-rows'),/2027-01毛利分账 25%.*¥3\.33未定稿2026-12.*2026-11———　?—未生成未计入合计2026-10.*¥0\.01Finance 已暂停显示合计¥1,500\.00¥300\.00¥1,200\.0080\.00%¥11\.11/);
 assert.match(f.text('partner-earnings-note'),/各月直接相加.*已定稿 ¥7\.78 \+ 未定稿 ¥3\.33.*缺 2026-11.*2026-10 在 Finance 已暂停/);for(const id of ['partner-recalculate','partner-pause','partner-events'])assert.equal(f.el(id).hidden,true);
 f.button('partner-detail-rows','2026-12').emit('click');await flush();assert.equal(f.el('partner-detail').hidden,false);assert.equal(f.el('partner-unit').value,'month');assert.equal(f.el('partner-month').value,'2026-12');assert.equal(f.el('partner-detail-month').value,'2026-12');assert.match(f.text('partner-detail-rows'),/甲公司/);assert.equal(f.text('partner-rows-title'),'客户金额');assert.equal(f.el('partner-recalculate').hidden,false);
 await choose(f,'partner-detail-unit','year');assert.equal(f.el('partner-detail').hidden,false);assert.equal(f.el('partner-period').value,'2026');assert.equal(f.text('partner-rows-title'),'每月金额');await choose(f,'partner-detail-range','2027');assert.equal(f.el('partner-period').value,'2027');assert.match(f.text('partner-detail-summary'),/¥3\.33未定稿，金额会变化统计时间2027 年/);
 await choose(f,'partner-detail-unit','month');await choose(f,'partner-detail-month','');assert.equal(f.el('partner-detail-month').value,'2026-12','an empty month keeps the current view');
 const none={...history,agencies:{[agency]:[not('2027-01','not_closed'),row('2026-12',{pending:2,cost_micro:null,profit_micro:null,estimate_fen:'0'}),not('2026-11','not_closed'),not('2026-10','not_closed')]}};
 f=await fixture({history:none});f.el('partner-month').value='2027-01';await choose(f,'partner-unit','year');assert.match(f.text('partner-rows'),/————没有金额/);assert.equal(f.text('partner-share'),'—');assert.doesNotMatch(f.text('partner-rows'),/¥0\.00/);
 await choose(f,'partner-period','2026');assert.match(f.text('partner-rows'),/¥500\.00待确认待确认—待确认缺 2026-10、2026-11/);assert.equal(f.text('partner-share'),'待确认');

 const idle=listOf(base);idle.agencies.push({...idle.agencies[0],id:'c'.repeat(32),name:'停用代理',enabled:false});f=await fixture({list:idle,history:{...none,agencies:{...none.agencies,['c'.repeat(32)]:none.months.map(m=>not(m,'not_closed'))}}});await choose(f,'partner-unit','all');assert.match(f.text('partner-share-note'),/1 位代理商缺月份/);assert.match(f.text('partner-rows'),/停用代理.*没有金额详情/);

 // Finance account: shown state, original password, own password, stop.
 const account={id:'b'.repeat(32),login:'partner-east',enabled:true,activated:true,own_password:true,original_password:true,credential_revision:'2',last_login_at:'1798100000',last_login_original:true};
 f=await fixture();await f.open();assert.match(f.text('partner-account-rows'),/还没有账号/);assert.equal(f.el('partner-account-form').hidden,false);
 f.el('partner-account-login').value='partner-east';f.el('partner-account-password').value='short';f.el('partner-account-save').emit('click');await flush();assert.equal(f.posts().length,0);assert.match(f.text('partner-account-note'),/至少 12 位/);
 f.el('partner-account-password').value=secret;f.el('partner-account-save').emit('click');await flush();
 assert.match(f.posts()[0].url,/management\/agencies\/a{32}\/accounts$/);assert.deepEqual({...f.posts()[0].body},{login:'partner-east',password:secret,expected_agency_revision:'4'});assert.equal(f.el('partner-account-password').value,'','password must not stay on the page');
 f=await fixture({accounts:[account]});await f.open();assert.match(f.text('partner-account-rows'),/partner-east · 正常代理商已改过密码 · 最近登录.*用的是初始密码/);assert.equal(f.el('partner-account-form').hidden,true);
 f.button('partner-account-rows','修改初始密码').emit('click');assert.equal(f.el('partner-account-login').disabled,true);f.el('partner-account-password').value=secret;f.el('partner-account-save').emit('click');await flush();
 assert.match(f.posts()[0].url,/management\/accounts\/b{32}\/password$/);assert.deepEqual({...f.posts()[0].body},{password:secret,clear_own:'false',expected_credential_revision:'2'});
 f.button('partner-account-rows','清除代理商自改密码').emit('click');await flush();assert.deepEqual({...f.posts()[1].body},{password:'',clear_own:'true',expected_credential_revision:'2'});
 f.button('partner-account-rows','停用账号').emit('click');await flush();assert.match(f.posts()[2].url,/v1\/accounts\/b{32}\/disable$/);assert.equal(f.posts()[2].body.expected_credential_revision,'2');
 f=await fixture({accounts:[{...account,enabled:false,own_password:false,last_login_at:'0'}]});await f.open();assert(f.button('partner-account-rows','启用账号'));assert(!f.button('partner-account-rows','清除代理商自改密码'));assert.match(f.text('partner-account-rows'),/已停用代理商还没改过密码 · 还没登录过/);
 f=await fixture({accounts:[account]});await f.open();f.button('partner-account-rows','修改初始密码').emit('click');f.el('partner-account-password').value=secret;f.el('partner-detail-close').emit('click');assert.equal(f.el('partner-account-password').value,'');
 f=await fixture({list:listOf(base,{can_manage:false,can_grant:false})});await f.open();assert.equal(f.el('partner-accounts').hidden,true);assert.equal(f.el('partner-recalculate').hidden,true);assert.equal(f.el('partner-enabled').hidden,true);assert.equal(f.el('partner-link-add').hidden,true);assert(!f.button('partner-link-rows','移除'));assert(!f.calls.some(c=>c.url.includes('/accounts?')));

 // Customers are linked by searching the group name inside the details.
 f=await fixture({list:linked});await f.open();assert.match(f.text('partner-link-rows'),/甲公司移除/);
 f.el('partner-link-search').value='示例';f.el('partner-link-search').emit('input');await flush();
 assert(f.calls.some(c=>c.url==='/usage/groups'));assert.match(f.text('partner-link-results'),/^示例客户添加$/);
 f.button('partner-link-results','添加').emit('click');await flush();assert.match(f.posts()[0].url,/\/associations$/);assert.deepEqual({...f.posts()[0].body},{group_id:'17',agency_id:agency,expected_revision:'0'});assert.match(f.text('partner-link-note'),/已关联/);
 f.el('partner-link-search').value='别家';f.el('partner-link-search').emit('input');await flush();assert.match(f.text('partner-link-results'),/别家客户已关联 另一代理/);assert(!f.button('partner-link-results','添加'),'a customer belongs to one agency');
 f.el('partner-link-search').value='甲公司';f.el('partner-link-search').emit('input');await flush();assert.match(f.text('partner-link-results'),/没有匹配/);
 f.button('partner-link-rows','移除').emit('click');await flush();assert.deepEqual({...f.posts()[1].body},{group_id:'11',agency_id:'',expected_revision:'6'});
 f=await fixture({list:linked,confirm:false});await f.open();f.button('partner-link-rows','移除').emit('click');await flush();assert.equal(f.posts().length,0);

 // Stopping asks first; a stopped agency stays listed and can be resumed.
 f=await fixture({confirm:false});await f.open();f.el('partner-enabled').emit('click');await flush();assert.equal(f.posts().length,0);
 f=await fixture();await f.open();assert.equal(f.text('partner-enabled'),'停用代理商');f.el('partner-enabled').emit('click');await flush();assert.match(f.posts()[0].url,/\/agencies\/a{32}\/enabled$/);assert.deepEqual({...f.posts()[0].body},{enabled:'false',expected_agency_revision:'4'});
 const stopped=listOf(base);stopped.agencies[0].enabled=false;f=await fixture({list:stopped,confirm:false});assert.match(f.text('partner-rows'),/已停用/);await f.open();assert.equal(f.el('partner-link-add').hidden,true);assert.equal(f.el('partner-recalculate').hidden,true);assert.equal(f.text('partner-enabled'),'启用代理商');f.el('partner-enabled').emit('click');await flush();assert.equal(f.posts()[0].body.enabled,'true');

 // Adding an agency: name, login and password together, whole percentages.
 const fill=(f,v)=>{for(const[k,x]of Object.entries(v))f.form.elements[k].value=x;},submit=async f=>{f.form.querySelectorAll=()=>[];await f.form.emit('submit');await flush();};
 f=await fixture();f.el('partner-add').emit('click');assert.equal(f.form.elements.method.value,'','the rule is open until it is chosen');assert.equal(f.el('partner-login-fields').hidden,false);
 for(const[bad,error]of [[{percent:'25.5'},/整数/],[{percent:'101'},/整数/],[{percent:''},/整数/],[{name:''},/名字/],[{login:'x'},/登录账号/],[{password:'short'},/至少 12 位/]]){fill(f,{name:'新代理',login:'partner-new',password:secret,method:'profit',percent:'30',...bad});await submit(f);assert.equal(f.posts().length,0);assert.match(f.text('partner-form-error'),error);}
 for(const percent of ['0','100','30']){fill(f,{name:'新代理',login:'partner-new',password:secret,method:'profit',percent});await submit(f);assert.equal(f.posts().at(-1).body.rate_bps,String(Number(percent)*100));if(percent!=='30')f.el('partner-add').emit('click');}
 {const g=await fixture();g.el('partner-add').emit('click');fill(g,{name:'新代理',login:'partner-new',password:secret});await submit(g);assert.equal(g.posts()[0].body.method,'');assert.equal(g.posts()[0].body.rate_bps,'0');}
 assert.deepEqual({...f.posts().at(-1).body},{id:'',name:'新代理',newapi_account:'',method:'profit',rate_bps:'3000',expected_revision:'0',login:'partner-new',expected_login_state:'',password:secret});assert.equal(f.form.elements.password.value,'');
 f=await fixture({post:()=>({status:409,body:{code:'LOGIN_TAKEN',error:'这个登录账号已被使用，请换一个'}})});f.el('partner-add').emit('click');fill(f,{name:'新代理',login:'partner-new',password:secret,percent:'30'});await submit(f);assert.match(f.text('partner-form-error'),/已被使用/);assert.equal(f.el('partner-editor').hidden,false);

 // Editing changes name, login and rule together; an empty password is kept.
 f=await fixture();f.button('partner-rows','编辑').emit('click');assert.equal(f.el('partner-login-fields').hidden,false);assert.equal(f.form.elements.login.value,'partner-east');assert.equal(f.form.elements.password.value,'');assert.equal(f.el('partner-password-required').hidden,true);assert.match(f.text('partner-login-hint'),/页面会退出/);
 fill(f,{login:'x'});await submit(f);assert.equal(f.posts().length,0);assert.match(f.text('partner-form-error'),/登录账号/);
 fill(f,{login:'partner-new',password:'short'});await submit(f);assert.equal(f.posts().length,0);assert.match(f.text('partner-form-error'),/至少 12 位/);
 fill(f,{name:'改名代理',password:''});await submit(f);assert.deepEqual({...f.posts()[0].body},{id:agency,name:'改名代理',newapi_account:'',method:'profit',rate_bps:'2500',expected_revision:'3',login:'partner-new',expected_login_state:'s1',password:''});
 f.el('partner-add').emit('click');assert.equal(f.form.elements.login.value,'');assert.equal(f.el('partner-password-required').hidden,false);assert.match(f.text('partner-login-hint'),/先记下来/);
 const bare=listOf(base);bare.agencies[0].logins='';f=await fixture({list:bare});f.button('partner-rows','编辑').emit('click');await submit(f);assert.equal(f.posts()[0].body.login,'','an agency without a login can still be edited');
 const several=listOf(base);several.agencies[0].logins='partner-a、partner-b';f=await fixture({list:several});f.button('partner-rows','编辑').emit('click');assert.equal(f.el('partner-login-fields').hidden,true);await submit(f);assert.equal(f.posts()[0].body.login,'');
 f=await fixture({post:()=>({status:409,body:{code:'STALE',error:'版本冲突'}})});f.button('partner-rows','编辑').emit('click');await submit(f);assert.match(f.text('partner-form-error'),/刷新后再改/);
 f=await fixture({post:()=>({status:403,body:{code:'AUTH_REQUIRED',error:'x'}})});f.button('partner-rows','编辑').emit('click');await submit(f);assert.match(f.text('partner-form-error'),/退出登录.*重新登录/);

 // A losing customer has a share of 0, which is a known amount.
 const zero={...base,estimate_fen:'0',customers:1,pending:0};f=await fixture({list:listOf(zero),detail:detailOf(zero,{items:[{group_id:'11',name:'甲公司',revenue_micro:'100000000',cost_micro:'150000000',profit_micro:'-50000000',estimate_fen:'0',cost_status:'confirmed'}]})});assert.equal(f.text('partner-share'),'¥0.00');await f.open();assert.match(f.text('partner-detail-rows'),/甲公司¥100\.00¥150\.00-¥50\.00-50\.00%¥0\.00/);

 // The retired "paid" rule cannot be saved again; without a choice the rule is open.
 const old=listOf(base);old.agencies[0].method='paid';f=await fixture({list:old});f.button('partner-rows','编辑').emit('click');assert.equal(f.form.elements.method.value,'');
 f.form.querySelectorAll=()=>[];f.form.elements.method.value='profit';f.form.elements.method.emit('change');await f.form.emit('submit');await flush();assert.equal(f.posts().length,0);assert.match(f.text('partner-form-error'),/请填写分账比例.*暂不设置（待定）/);
 f.form.elements.percent.value='25';await f.form.emit('submit');await flush();assert.equal(f.posts()[0].body.method,'profit');assert.equal(f.posts()[0].body.rate_bps,'2500');
 // A configured rule can be taken back; the rate is locked and never sent.
 f=await fixture();f.form.querySelectorAll=()=>Object.values(f.form.elements);f.button('partner-rows','编辑').emit('click');assert.equal(f.form.elements.percent.value,'25');assert.equal(f.form.elements.percent.disabled,false);
 f.form.elements.method.value='';f.form.elements.method.emit('change');assert.equal(f.form.elements.percent.disabled,true);assert.equal(f.form.elements.percent.value,'');assert.equal(f.el('partner-percent-required').hidden,true);assert.match(f.text('partner-rule-hint'),/暂时不定也可以保存.*没有可分金额/);
 await f.form.emit('submit');await flush();assert.equal(f.posts()[0].body.method,'');assert.equal(f.posts()[0].body.rate_bps,'0');
 // A refused save leaves the locked rate locked.
 f=await fixture({post:()=>({status:409,body:{code:'STALE',error:'x'}})});f.form.querySelectorAll=()=>Object.values(f.form.elements);f.button('partner-rows','编辑').emit('click');f.form.elements.method.value='';f.form.elements.method.emit('change');await f.form.emit('submit');await flush();assert.equal(f.form.elements.percent.disabled,true);assert.equal(f.form.elements.method.disabled,false);
 // An open rule shows consumption, cost and profit, says so and has no share.
 {const none={...base,method:'',rate_bps:'0',estimate_fen:'0',pending:0,customers:1,revenue_micro:'300000000',cost_micro:'100000000',profit_micro:'200000000'},item={group_id:'11',name:'甲公司',revenue_micro:'300000000',cost_micro:'100000000',profit_micro:'200000000',estimate_fen:null,cost_status:'allocated'};
  const undecided=listOf(none);undecided.agencies[0]={...undecided.agencies[0],method:'',rate_bps:null};
  f=await fixture({list:undecided,detail:detailOf(none,{items:[item]})});assert.match(f.text('partner-rows'),/分配规则待定1 家¥300\.00¥100\.00¥200\.0066\.67%待定/);assert.doesNotMatch(f.text('partner-rows'),/本月按|待确认/);
  assert.equal(f.text('partner-share'),'—');assert.match(f.text('partner-share-note'),/1 位代理商分配规则待定，未计入/);assert.equal(f.text('partner-income'),'¥300.00');
  await f.open();assert.match(f.text('partner-detail-subtitle'),/分配规则待定/);assert.match(f.text('partner-detail-rows'),/甲公司¥300\.00¥100\.00¥200\.0066\.67%待定/);assert.match(f.text('partner-earnings-note'),/当前分配规则待定，没有可分金额。第 1 版/);
  // The rule was set later: the finished month stays and says how to add it.
  const later=listOf(none);f=await fixture({list:later,detail:detailOf(none,{items:[item]})});assert.match(f.text('partner-rows'),/毛利分账 25%本月分配规则待定/);await f.open();assert.match(f.text('partner-earnings-note'),/请点“重新计算本月”/);
  const running={...none,state:'provisional',version:'0',latest_sequence:'0'};const live=listOf(running);live.agencies[0]={...live.agencies[0],method:'',rate_bps:null};f=await fixture({list:live,detail:detailOf(running,{items:[item]})});assert.match(f.text('partner-rows'),/待定（未定稿）/);await f.open();assert.match(f.text('partner-earnings-note'),/分配规则待定，只显示消费、成本、毛利和毛利率/);
  // Periods add only months with a rule and name the others.
  const month=(m,v)=>({...none,...v,month:m}),ruled={method:'profit',rate_bps:'2500',estimate_fen:'5000'};
  f=await fixture({list:undecided,history:{currency:'CNY',months:['2026-12','2026-11'],agencies:{[agency]:[month('2026-12',{}),month('2026-11',ruled)]}}});f.el('partner-unit').value='all';f.el('partner-unit').emit('change');await flush();
  assert.equal(f.text('partner-income'),'¥600.00');assert.equal(f.text('partner-share'),'¥50.00');assert.match(f.text('partner-rows'),/¥50\.002026-12 分配规则待定，未计入/);await f.open();assert.match(f.text('partner-detail-rows'),/2026-12分配规则待定¥300\.00.*待定.*2026-11毛利分账 25%¥300\.00.*¥50\.00.*合计¥600\.00/);
  f=await fixture({list:undecided,history:{currency:'CNY',months:['2026-12'],agencies:{[agency]:[month('2026-12',{})]}}});f.el('partner-unit').value='all';f.el('partner-unit').emit('change');await flush();assert.equal(f.text('partner-share'),'—');assert.match(f.text('partner-rows'),/66\.67%待定/);}
 // Taking the rule back says that finished months hide their share as well.
 f=await fixture();f.button('partner-rows','编辑').emit('click');assert.match(f.text('partner-rule-hint'),/修改只影响还没定稿的月份/);f.form.elements.method.value='';f.form.elements.method.emit('change');assert.match(f.text('partner-rule-hint'),/所有月份（包括已定稿的）都不显示可分金额/);assert.doesNotMatch(f.text('partner-rule-hint'),/修改只影响/);
 // Opening another partner never leaves the previous partner's account buttons.
 {const other='c'.repeat(32),two=listOf(base);two.agencies.push({...two.agencies[0],id:other,name:'另一代理',logins:'partner-west'});
  const row={id:'b'.repeat(32),login:'partner-east',enabled:true,activated:true,original_password:true,own_password:false,credential_revision:'2',last_login_at:'0'};let fail;
  f=await fixture({list:two,accountsReply:(url,reply)=>url.includes(other)?new Promise(r=>fail=()=>r(reply({status:503,body:{error:'暂不可用'}}))):reply({status:200,body:{items:[row]}})});
  await f.open();assert(f.button('partner-account-rows','停用账号'));f.el('partner-detail-done').emit('click');
  f.el('partner-rows').walk().filter(n=>n.tag==='button'&&n.textContent==='详情')[1].emit('click');
  assert.equal(f.text('partner-detail-title'),'另一代理');assert.equal(f.text('partner-account-rows'),'');await flush();assert.equal(f.text('partner-account-rows'),'');
  fail();await flush();assert.equal(f.text('partner-account-rows'),'');assert.match(f.text('partner-account-note'),/登录账号读取失败/);assert.equal(f.posts().length,0);
  f=await fixture({accounts:[row],confirm:false});await f.open();f.button('partner-account-rows','停用账号').emit('click');await flush();assert.equal(f.posts().length,0);}

 // A generated month keeps its own rule and customers; a moved customer counts once.
 {const other='c'.repeat(32),frozen={...base,customers:1,pending:0,revenue_micro:'100000000',cost_micro:'60000000',profit_micro:'40000000',estimate_fen:'1000'},moved=listOf(frozen);
  moved.agencies[0]={...moved.agencies[0],method:'revenue',rate_bps:'100'};moved.agencies.push({...moved.agencies[0],id:other,name:'另一代理',earnings:{state:'not_generated',version:'0',customers:0,pending:0}});
  moved.customers=[{group_id:'11',directory_epoch:'d',agency_id:other,name:'甲公司',revenue_micro:'100000000',cost_micro:'60000000',profit_micro:'40000000',counted_elsewhere:true}];
  f=await fixture({list:moved,detail:{...detailOf(moved.agencies[1].earnings),items:[],version:'0',latest_sequence:'2'}});
  assert.equal(f.text('partner-income'),'¥100.00');assert.match(f.text('partner-rows'),/消费分账 1%本月按 毛利分账 25%0 家本月计 1 家¥100\.00/);
  f.el('partner-rows').walk().filter(n=>n.tag==='button'&&n.textContent==='详情')[1].emit('click');await flush();assert.match(f.text('partner-detail-rows'),/甲公司（本月已计入其他代理商）—————/);}

 // A deleted group is named as such and can be removed.
 {const gone=listOf(base,{customers:[]});gone.groups=[{group_id:'11',directory_epoch:'d',agency_id:agency,revision:'6'}];
  f=await fixture({list:gone});await f.open();assert.match(f.text('partner-link-rows'),/分组 #11（分组已删除）移除/);f.button('partner-link-rows','移除').emit('click');await flush();
  assert.deepEqual({...f.posts()[0].body},{group_id:'11',agency_id:'',expected_revision:'6'});}
 console.log(JSON.stringify({ok:true}));
})().catch(e=>{console.error(e);process.exitCode=1;});
