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
const flush=async()=>{for(let i=0;i<60;i++)await Promise.resolve();};
const agency='a'.repeat(32),base={state:'shown',version:'1',close_sequence:'2',latest_sequence:'2',kind:'first',method:'profit',rate_bps:'2500',recorded_at:'1798100000',estimate_fen:'5000',customers:2,pending:1};
const listOf=(earnings,extra={})=>({currency:'CNY',agencies:[{id:agency,name:'华东代理',newapi_account:'',method:'profit',rate_bps:'2500',revision:'3',agency_revision:'4',earnings}],groups:[],customers:[{group_id:'11',directory_epoch:'d',agency_id:agency,name:'甲公司',revenue_micro:'300000000'}],directory_epoch:'d',can_manage:true,can_grant:true,automatic:{enabled:true,checked_at:'1798100000',problem:''},...extra});
const detailOf=(earnings,extra={})=>({...earnings,problem:'',events:[{action:'earnings.recalculate',reason:'按当前比例和客户关联重新计算',at:'1798100000'}],items:[{group_id:'11',name:'甲公司',revenue_micro:'300000000',cost_micro:'100000000',profit_micro:'200000000',estimate_fen:'5000',cost_status:'confirmed'},{group_id:'12',name:'乙公司',revenue_micro:'200000000',cost_micro:null,profit_micro:null,estimate_fen:null,cost_status:'pending'}],...extra});
async function fixture({list=listOf(base),detail=detailOf(base),accounts=[],post=()=>({status:201,body:{resource_id:'x'}}),confirm=true}={}){
 const nodes=new Map(),calls=[],body=new Node('body');
 for(const id of html.matchAll(/ id="([^"]+)"([^>]*)/g)){const n=new Node();n.hidden=/ hidden/.test(id[2]);nodes.set(id[1],n);}
 const form=nodes.get('partner-form');form.elements={};for(const n of ['name','account','method','percent'])form.elements[n]=new Node('input');form.reset=()=>{for(const n of Object.values(form.elements))n.value='';};
 for(const id of html.matchAll(/<button[^>]* id="([^"]+)"/g))nodes.get(id[1]).tag='button';
 const buttons=[...html.slice(html.indexOf('id="partner-detail"')).matchAll(/<button[^>]* id="([^"]+)"/g)].map(m=>nodes.get(m[1]));
 nodes.get('partner-detail').querySelectorAll=()=>[...buttons,...nodes.get('partner-account-rows').walk().filter(n=>n.tag==='button')];
 const fetch=async(url,opt)=>{const sent=opt.body?JSON.parse(opt.body):null;calls.push({url,method:opt.method,body:sent,headers:opt.headers});
  const reply=v=>({ok:v.status<400,status:v.status,json:async()=>v.body}),month=new URLSearchParams(url.split('?')[1]).get('month');
  if(opt.method==='POST')return reply(post(url,sent));
  if(url.includes('/earnings?'))return reply({status:200,body:{...(typeof detail==='function'?detail():detail),month}});
  if(url.includes('/accounts?'))return reply({status:200,body:{items:accounts}});
  return reply({status:200,body:{...(typeof list==='function'?list():list),month}});};
 const window={addEventListener(){},confirm:()=>confirm,monitorNavigate(){}};let uuid=0;
 const document={documentElement:{dataset:{referralEnabled:'true'}},body,cookie:'__Host-monitor_referral_csrf=csrf',activeElement:new Node(),getElementById:id=>nodes.get(id)||null,createElement:t=>new Node(t),querySelectorAll:()=>[],addEventListener(){}};
 const context=vm.createContext({window,document,fetch,crypto:{randomUUID:()=>'key-'+(++uuid)},setTimeout:f=>f(),URLSearchParams});
 vm.runInContext('const IS_ROOT=true;',context);vm.runInContext(code,context);
 const f={el:id=>nodes.get(id),calls,window,form,posts:()=>calls.filter(c=>c.method==='POST'),text:id=>nodes.get(id).textContent,button:(id,label)=>nodes.get(id).walk().find(n=>n.tag==='button'&&n.textContent===label)};
 await window.MonitorAgency.activate();await flush();
 f.open=async()=>{f.button('partner-rows','详情').emit('click');await flush();};
 return f;
}
(async()=>{
 let f=await fixture();
 assert.match(f.text('partner-rows'),/华东代理.*毛利分账.*25\.00%.*¥300\.00.*¥50\.00（另 1 家待确认）/);
 assert.match(f.text('partner-automatic'),/上次检查.*正常/);
 await f.open();
 assert.equal(f.el('partner-detail').hidden,false);
 assert.match(f.text('partner-detail-rows'),/甲公司¥300\.00¥100\.00¥200\.00¥50\.00乙公司¥200\.00待确认待确认待确认/);
 assert.match(f.text('partner-earnings-note'),/Finance 正在显示本月.*毛利分账 25\.00%.*第 1 版.*定稿第 2 版/);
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
 assert.equal(f.el('partner-recalculate').hidden,true);assert.equal(f.el('partner-pause').hidden,true);assert.match(f.text('partner-earnings-note'),/对账还没定稿/);
 const missing={...open,state:'not_generated',latest_sequence:'2'};f=await fixture({list:listOf(missing),detail:detailOf(missing,{items:[],events:[],problem:'OVERLAP'})});await f.open();assert.equal(f.text('partner-recalculate'),'生成本月收益');assert.match(f.text('partner-earnings-note'),/另一个代理商/);
 const all={...base,estimate_fen:null,customers:1,pending:1};f=await fixture({list:listOf(all)});assert.match(f.text('partner-rows'),/待确认/);assert.doesNotMatch(f.text('partner-rows'),/¥0\.00/);
 f=await fixture({list:listOf(base,{automatic:{enabled:false,checked_at:'0',problem:''}})});assert.match(f.text('partner-automatic'),/未启动/);
 f=await fixture({list:listOf(base,{automatic:{enabled:true,checked_at:'1798100000',problem:'RECON_UNAVAILABLE'}})});assert.match(f.text('partner-automatic'),/连不上对账程序/);

 // Finance account: recipient is required, the code appears once, then clears.
 f=await fixture({post:()=>({status:201,body:{activation_token:'one-time-code'}})});await f.open();
 f.el('partner-account-login').value='partner-east';f.el('partner-account-create').emit('click');await flush();assert.equal(f.posts().length,0);assert.match(f.text('partner-account-note'),/激活码交给谁/);
 f.el('partner-account-recipient').value='张三，电话已核对';f.el('partner-account-create').emit('click');await flush();
 assert.deepEqual({...f.posts()[0].body},{login:'partner-east',recipient_proof:'张三，电话已核对',reason:'开通 Finance 账号',expected_agency_revision:'4'});
 assert.equal(f.text('partner-activation-code'),'one-time-code');assert.equal(f.el('partner-activation').hidden,false);
 f.el('partner-detail-close').emit('click');assert.equal(f.text('partner-activation-code'),'');assert.equal(f.el('partner-activation').hidden,true);
 const account={id:'b'.repeat(32),login:'partner-east',enabled:true,activated:true,credential_revision:'2'};
 f=await fixture({accounts:[account]});await f.open();assert.match(f.text('partner-account-rows'),/partner-east · 正常/);
 f.button('partner-account-rows','停用').emit('click');await flush();assert.match(f.posts()[0].url,/\/disable$/);assert.equal(f.posts()[0].body.expected_credential_revision,'2');
 f.el('partner-account-recipient').value='张三';f.button('partner-account-rows','重置密码').emit('click');await flush();assert.match(f.posts()[1].url,/\/reset$/);
 f=await fixture({accounts:[{...account,enabled:false}]});await f.open();assert(f.button('partner-account-rows','启用'));assert(!f.button('partner-account-rows','重置密码'));
 f=await fixture({list:listOf(base,{can_manage:false,can_grant:false})});await f.open();assert.equal(f.el('partner-accounts').hidden,true);assert.equal(f.el('partner-recalculate').hidden,true);assert(!f.calls.some(c=>c.url.includes('/accounts?')));

 // The retired "paid" rule cannot be saved again without a new choice.
 const old=listOf(base);old.agencies[0].method='paid';f=await fixture({list:old});f.button('partner-rows','编辑').emit('click');assert.equal(f.form.elements.method.value,'');
 f.form.querySelectorAll=()=>[];await f.form.emit('submit');await flush();assert.equal(f.posts().length,0);assert.match(f.text('partner-form-error'),/请选择分账方式/);
 f.form.elements.method.value='profit';await f.form.emit('submit');await flush();assert.equal(f.posts()[0].body.method,'profit');assert.equal(f.posts()[0].body.rate_bps,'2500');
 console.log(JSON.stringify({ok:true}));
})().catch(e=>{console.error(e);process.exitCode=1;});
