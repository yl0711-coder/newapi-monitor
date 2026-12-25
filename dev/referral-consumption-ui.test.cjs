'use strict';
const assert = require('node:assert/strict'), fs = require('node:fs'), vm = require('node:vm'), path = require('node:path');
const code = fs.readFileSync(path.join(__dirname, '../monitor/referral_consumption.js'), 'utf8');
class Node {
 constructor(){ this.value=''; this.textContent=''; this.hidden=true; this.disabled=true; this.children=[]; this.events={}; }
 addEventListener(k,f){ this.events[k]=f; }
 append(n){ this.children.push(n); if(!this.value)this.value=n.value; }
 replaceChildren(){ this.children=[]; this.value=''; }
 emit(k){ return this.events[k]?.({preventDefault(){}}); }
}
const flush=async()=>{for(let i=0;i<45;i++)await Promise.resolve();};
const ok=data=>({ok:true,json:async()=>data});
async function fixture(handler,canImport=false){
 const nodes=new Map(),events={};
 const el=id=>{if(!nodes.has(id))nodes.set(id,new Node());return nodes.get(id);};
 const fetch=async(url,opt)=>{
  if(!url.includes('/calculations'))assert.equal(opt.method,undefined); // Review GET cannot create a trial.
  if(url.endsWith('/import-sources'))return ok({items:[{source_ref:'source',month:'2026-11',basis:'fixed-close',can_import:canImport,agency_id:'agency-one',agency_name:'代理一',version:'定稿第2版'},{source_ref:'daily-source',daily:true,month:'2026-11',basis:'current-calculation',can_import:canImport,agency_id:'agency-one',agency_name:'代理一',version:'组织日报'}]});
  if(url.includes('/organizations?'))return ok({items:[{organization_id:'org-one',name:'公司一'},{organization_id:'org-two',name:'公司二'}],next:'org-next'});
  if(url.includes('/agencies?'))return ok({items:[{id:'agency-one',name:'代理一'}],next:''});
  return handler(url,opt);
 };
 let sequence=0;
 vm.runInNewContext(code,{document:{cookie:'__Host-monitor_referral_csrf=csrf',getElementById:el,createElement:()=>new Node()},window:{addEventListener:(k,f)=>{events[k]=f;}},location:{reload(){}},crypto:{randomUUID:()=>`command-${++sequence}`},fetch});
 await flush();return{el,events};
}
(async()=>{
 const result={month:'2026-11',basis:'fixed-close',status:'ready',reason:'',usage_micro:'480000000',subscription_micro:'12000000'};
 const f=await fixture(()=>ok(result));
 assert.equal(f.el('consumption-load').disabled,false);
 assert.equal(f.el('consumption-source').children.length,1,'daily cannot be selected for a monthly trial');
 f.el('consumption-form').emit('submit');await flush();
 assert.equal(f.el('consumption-usage').textContent,'¥480.000000');
 assert.equal(f.el('consumption-subscription').textContent,'¥12.000000');
 f.el('consumption-org').value='org-two';f.el('consumption-org').emit('change');
 assert.equal(f.el('consumption-result').hidden,true);assert.equal(f.el('consumption-usage').textContent,'');
 const gap=await fixture(()=>ok({...result,status:'pending',reason:'membership_requires_slices',usage_micro:null,subscription_micro:null}));
 gap.el('consumption-form').emit('submit');await flush();assert.equal(gap.el('consumption-usage').textContent,'待核对');
 const precise=await fixture(()=>ok({...result,usage_micro:'9223372036854775807',subscription_micro:'0'}));
 precise.el('consumption-form').emit('submit');await flush();
 assert.equal(precise.el('consumption-usage').textContent,'¥9223372036854.775807');
 assert.equal(precise.el('consumption-subscription').textContent,'¥0.000000');
 let finish;
 const late=await fixture(()=>new Promise(resolve=>{finish=resolve;}));
 late.el('consumption-form').emit('submit');await flush();assert.equal(late.el('consumption-agency').disabled,true);
 late.events.pagehide();finish(ok(result));await flush();
 assert.equal(late.el('consumption-result').hidden,true);assert.equal(late.el('consumption-usage').textContent,'');assert.equal(late.el('consumption-org').children.length,0);
 assert.equal(f.el('trial-controls').hidden,true);
 const accepted={state:'accepted',internal_only:true,not_payable:true,status:'reference_only',reason:'not_settlement_authorized',currency:'CNY',rate_bps:'2500',method:'profit',cost_quality:'unverified',cost_micro:'160000000',profit_micro:'320000000',commission_fen:'8000',retained_micro:'240000000'};
 const calls=[];let current=accepted;
 const trial=await fixture((url,opt)=>{
  if(!url.includes('/calculations'))return ok(result);
  calls.push({url,opt});return ok(opt.method==='POST'?{job_id:'job'}:current);
 },true);
 trial.el('consumption-form').emit('submit');await flush();assert.equal(calls.length,0);
 assert.equal(trial.el('trial-controls').hidden,false);assert.equal(trial.el('trial-submit').disabled,true);
 function fill(view){view.el('trial-cost-basis').value='after_company_adjustments';view.el('trial-cost-basis').emit('change');view.el('trial-reason').value='内部比较';view.el('trial-reason').emit('input');}
 fill(trial);assert.equal(trial.el('trial-submit').disabled,false);
 trial.el('trial-form').emit('submit');trial.el('trial-form').emit('submit');await flush();
 assert.equal(calls.filter(c=>c.opt.method==='POST').length,1);assert.equal(calls[0].opt.headers['X-Referral-CSRF'],'csrf');
 assert.deepEqual(JSON.parse(calls[0].opt.body),{source_ref:'source',organization_id:'org-one',cost_basis:'after_company_adjustments',reason:'内部比较'});
 assert.equal(trial.el('consumption-usage').textContent,'¥480.000000');assert.equal(trial.el('trial-commission').textContent,'¥80.00');assert.equal(trial.el('trial-profit').textContent,'¥320.000000');
 trial.el('trial-refresh').emit('click');await flush();assert.equal(calls.filter(c=>c.opt.method==='POST').length,1);
 current={...accepted,status:'pending',reason:'cost_unknown',cost_micro:null,profit_micro:null,commission_fen:null,retained_micro:null};
 trial.el('trial-refresh').emit('click');await flush();assert.equal(trial.el('trial-commission').textContent,'待核对');
 current={...accepted,status:'stale',reason:'dependencies_changed'};
 trial.el('trial-refresh').emit('click');await flush();assert.equal(trial.el('trial-result').hidden,true);assert.equal(trial.el('trial-commission').textContent,'');
 assert.equal(trial.el('consumption-usage').textContent,'');assert.equal(trial.el('consumption-result').hidden,true);
 trial.el('consumption-org').value='org-two';trial.el('consumption-org').emit('change');assert.equal(trial.el('trial-controls').hidden,true);assert.equal(trial.el('trial-refresh').disabled,true);
 const retried=[];let fail=true;
 const retry=await fixture((url,opt)=>{if(!url.includes('/calculations'))return ok(result);if(opt.method==='POST'){retried.push([opt.headers['Idempotency-Key'],opt.body]);if(fail){fail=false;throw Error('连接中断');}return ok({job_id:'job'});}return ok(accepted);},true);
 retry.el('consumption-form').emit('submit');await flush();fill(retry);retry.el('trial-form').emit('submit');await flush();retry.el('trial-form').emit('submit');await flush();
 assert.equal(retried.length,2);assert.deepEqual(retried[0],retried[1]);
 let denied=false;
 const revoke=await fixture((url,opt)=>!url.includes('/calculations')?ok(result):opt.method==='POST'?ok({job_id:'job'}):denied?{ok:false,status:403,json:async()=>({error:'权限已变化'})}:ok(accepted),true);
 revoke.el('consumption-form').emit('submit');await flush();fill(revoke);revoke.el('trial-form').emit('submit');await flush();assert.equal(revoke.el('trial-commission').textContent,'¥80.00');
 denied=true;revoke.el('trial-refresh').emit('click');await flush();assert.equal(revoke.el('trial-commission').textContent,'');assert.equal(revoke.el('consumption-usage').textContent,'');assert.equal(revoke.el('trial-controls').hidden,true);
 let delayed;
 const gone=await fixture((url,opt)=>!url.includes('/calculations')?ok(result):opt.method==='POST'?ok({job_id:'job'}):new Promise(resolve=>{delayed=resolve;}),true);
 gone.el('consumption-form').emit('submit');await flush();fill(gone);gone.el('trial-form').emit('submit');await flush();gone.events.pagehide();delayed(ok(accepted));await flush();assert.equal(gone.el('trial-result').hidden,true);assert.equal(gone.el('trial-commission').textContent,'');
 console.log(JSON.stringify({ok:true,scenarios:['review GET only','scoped selectors and pagination','480 refund result','selection clears values','unknown is not zero','big integer precision','leave suppresses delayed result','read-only trial controls hidden','no calculation on review','explicit basis and reason','one in-flight trial','CSRF and no client rate','persisted result read-only refresh','pending and stale clear money','unknown submission retries same key and payload','revocation clears all money and locks trial','leave suppresses delayed trial']}));
})().catch(e=>{console.error(e);process.exitCode=1;});
