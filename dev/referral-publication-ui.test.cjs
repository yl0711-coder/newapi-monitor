'use strict';
const assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm'),path=require('node:path');
class Node {
 constructor(){this.value='';this.textContent='';this.hidden=true;this.disabled=false;this.children=[];this.events={};}
 addEventListener(k,f){(this.events[k]||=[]).push(f);}
 append(n){this.children.push(n);if(!this.value)this.value=n.value;}
 replaceChildren(){this.children=[];this.value='';}
 emit(k){for(const f of this.events[k]||[])f({preventDefault(){}});}
}
const flush=async()=>{for(let i=0;i<100;i++)await Promise.resolve();};
const ok=data=>({ok:true,json:async()=>data});
const code=fs.readFileSync(path.join(__dirname,'../monitor/referral_publication.js'),'utf8');
const item={alias:'获准简称',month:'2026-11',basis:'fixed-close',from:'2026-11-01',until:'2026-12-01',coverage:'月合计',usage_micro:'480000000'};
async function fixture(handler,overrides={},setup={}){
 const nodes=new Map(),events={},calls=[];
 const el=id=>{if(!nodes.has(id))nodes.set(id,new Node());return nodes.get(id);};
 el('publication-purpose').value='usage';
 let seq=0;
 const fetch=async(url,opt)=>{
  calls.push({url,opt});
  if(url.endsWith('/import-sources'))return ok({items:setup.sources||[{source_ref:'source',month:'2026-11',basis:'fixed-close',can_import:true,agency_id:'agency',agency_name:'代理',version:'定稿第2版'}]});
  if(url.includes('/agencies?'))return ok({items:setup.agencies||[{id:'agency',name:'代理'}],next:''});
  if(url.includes('/organizations?'))return ok({items:[{organization_id:'org',name:'组织'}],next:''});
  if(url.includes('/accounts?'))return ok({items:[{id:'principal',login:'agent',enabled:true}],next:''});
  if(url.includes('/publications?'))return ok({revision:'0',actions:'60'});
  if(url.includes('/reviews/')&&opt.method==='GET')return setup.readReview?setup.readReview(url,opt):ok({review_id:'a'.repeat(32),agency_id:'agency',organization_id:'org',principal_id:'principal',month:'2026-11',purpose:'usage',consent_ref:'明确同意',review_context:{agency_name:'代理',recipient_login:'recipient-a',valid_from:'1798000000',valid_until:'1798194224',valid:true},author_person:'author',viewer_person:'author',expected_revision:'0',current_revision:'0',actions:'60',decisions:[],item,...overrides});
  return handler(url,opt);
 };
 vm.runInNewContext(code,{document:{cookie:'__Host-monitor_referral_csrf=csrf',getElementById:el,createElement:()=>new Node()},window:{addEventListener:(k,f)=>events[k]=f},location:{reload(){}},crypto:{randomUUID:()=>`key-${++seq}`},fetch});
 await flush();return{el,events,calls};
}
function fill(f){for(const [k,v]of Object.entries({alias:'客户',consent:'同意凭证',until:'2026-12-24T18:30',reason:'合成'}))f.el('publication-'+k).value=v;}
(async()=>{
 const f=await fixture((url,opt)=>ok(url.endsWith('/editions/preview')?{preview_ref:'b'.repeat(64),item}:{review_id:'a'.repeat(32)}));fill(f);
 assert.equal(f.calls.some(c=>c.opt.method==='POST'),false);
 f.el('publication-preview-form').emit('submit');await flush();
 assert.match(f.el('publication-preview-text').textContent,/480\.000000/);
 f.el('publication-create').emit('click');f.el('publication-create').emit('click');await flush();
 assert.equal(f.calls.filter(c=>c.url.endsWith('/reviews')&&c.opt.method==='POST').length,1);
 assert.equal(f.el('publication-verify').disabled,true);assert.equal(f.el('publication-approve').disabled,true);assert.equal(f.el('publication-publish').disabled,true);
 f.el('publication-org').value='another';f.el('publication-org').emit('change');assert.equal(f.el('publication-review-result').hidden,true);
 let fail=true;const posted=[];
 const retry=await fixture((url,opt)=>{
  if(url.endsWith('/editions/preview'))return ok({preview_ref:'b'.repeat(64),item});
  if(url.endsWith('/reviews')){posted.push([opt.headers['Idempotency-Key'],opt.body]);if(fail){fail=false;throw Error('连接中断');}return ok({review_id:'a'.repeat(32)});}
 });fill(retry);retry.el('publication-preview-form').emit('submit');await flush();retry.el('publication-create').emit('click');await flush();
 assert.equal(retry.el('publication-retry').hidden,false);assert.equal(retry.el('publication-preview').disabled,true);
 retry.el('publication-preview-form').emit('submit');await flush();assert.equal(posted.length,1);
 retry.el('publication-retry').emit('click');await flush();assert.equal(posted.length,2);assert.deepEqual(posted[0],posted[1]);
 const reader=await fixture(()=>ok({}),{actions:'0',viewer_person:'reader'});reader.el('publication-review-id').value='a'.repeat(32);reader.el('publication-review-form').emit('submit');await flush();
 for(const k of ['verify','approve','reject','publish','withdraw'])assert.equal(reader.el('publication-'+k).disabled,true);
 let finish;
 const late=await fixture((url)=>url.endsWith('/editions/preview')?ok({preview_ref:'b'.repeat(64),item}):new Promise(resolve=>finish=resolve));fill(late);
 late.el('publication-preview-form').emit('submit');await flush();late.el('publication-create').emit('click');await flush();late.events.pagehide();finish(ok({review_id:'a'.repeat(32)}));await flush();
 assert.equal(late.el('publication-review-id').value,'');assert.equal(late.el('publication-review-result').hidden,true);assert.equal(late.el('publication-principal').children.length,0);

 const estimateItem={...item,usage_micro:undefined,estimate_fen:'8000',estimate_status:'estimate_not_payable'};
 const estimateCalls=[];
 const estimate=await fixture((url,opt)=>{estimateCalls.push({url,opt});return ok({preview_ref:'b'.repeat(64),item:estimateItem});});fill(estimate);
 estimate.el('publication-purpose').value='estimate';estimate.el('publication-purpose').emit('change');
 assert.equal(estimate.el('publication-estimate-fields').hidden,false);
 estimate.el('publication-preview-form').emit('submit');await flush();assert.equal(estimateCalls.length,0);
 for(const [k,v]of Object.entries({trial:'e'.repeat(32),'cost-evidence':'核证共享池','policy-acceptance':'明确成本口径','inference-consent':'具名跨页面反推同意'}))estimate.el('publication-'+k).value=v;
 estimate.el('publication-preview-form').emit('submit');await flush();assert.match(estimate.el('publication-preview-text').textContent,/预计收益 ¥80\.00/);
 const estimateBody=JSON.parse(estimateCalls[0].opt.body);assert.equal(estimateBody.trial_id,'e'.repeat(32));assert.equal(estimateBody.inference_consent_ref,'具名跨页面反推同意');assert.equal(estimateBody.estimate_fen,undefined);
 estimate.el('publication-monthly-consent').value='具名月成本、毛利及规则披露';estimate.el('publication-monthly-consent').emit('input');assert.equal(estimate.el('publication-preview-result').hidden,true);estimate.el('publication-preview-form').emit('submit');await flush();assert.equal(JSON.parse(estimateCalls.at(-1).opt.body).monthly_consent_ref,'具名月成本、毛利及规则披露');
 estimate.el('publication-policy-acceptance').emit('input');assert.equal(estimate.el('publication-preview-result').hidden,true);
 estimate.el('publication-purpose').value='usage';estimate.el('publication-purpose').emit('change');estimate.el('publication-preview-form').emit('submit');await flush();
 const usageBody=JSON.parse(estimateCalls.at(-1).opt.body);assert.equal(usageBody.trial_id,undefined);assert.equal(usageBody.inference_consent_ref,undefined);
 const dailyItem={...item,alias:'示例客户',usage_micro:undefined,basis:'current-calculation',as_of:'1798100000',daily_cost_basis:'after_company_adjustments',days:[{day:'2026-11-01',revenue_micro:'1100000',cost_micro:null,revenue_status:'known',cost_status:'pending'}]};
 const daily=await fixture((url)=>{
  if(url.endsWith('/daily-calculations'))return ok({job_id:'d'.repeat(32)});
  if(url.includes('/daily-calculations/'))return ok({state:'accepted',status:'ready',snapshot_id:'e'.repeat(32),organization_name:'示例客户'});
  return ok({preview_ref:'b'.repeat(64),item:dailyItem});
 },{}, {sources:[{source_ref:'monthly',month:'2026-11',can_import:true,agency_id:'agency',version:'定稿2'},{source_ref:'daily',month:'2026-11',can_import:true,agency_id:'agency',version:'组织日报',daily:true}]});
 fill(daily);assert.equal(daily.el('publication-source').value,'monthly');
 daily.el('publication-purpose').value='daily';daily.el('publication-purpose').emit('change');assert.equal(daily.el('publication-consent').value,'','changing source kind clears old consent');fill(daily);daily.el('publication-daily-basis').value='after_company_adjustments';
 assert.equal(daily.el('publication-source').value,'daily');assert.equal(daily.el('publication-daily-fields').hidden,false);
 daily.el('publication-daily-build').emit('click');await flush();assert.equal(daily.el('publication-daily-snapshot').value,'e'.repeat(32));assert.equal(daily.el('publication-alias').value,'示例客户');
 daily.el('publication-daily-build').emit('click');await flush();assert.equal(daily.calls.filter(c=>c.url.endsWith('/daily-calculations')&&c.opt.method==='POST').length,1,'reread must not resubmit task');
 daily.el('publication-daily-cost-consent').value='具名日成本及反推同意';daily.el('publication-daily-basis-consent').value='公司调整后口径同意';
 daily.el('publication-preview-form').emit('submit');await flush();const dailyBody=JSON.parse(daily.calls.filter(c=>c.url.endsWith('/editions/preview')).at(-1).opt.body);
 assert.equal(dailyBody.daily_snapshot_id,'e'.repeat(32));assert.equal(dailyBody.daily_cost_consent_ref,'具名日成本及反推同意');assert.equal(dailyBody.trial_id,undefined);assert.match(daily.el('publication-preview-text').textContent,/2026-11-01：收入 ¥1\.100000.*成本 待核/);
 daily.el('publication-daily-basis').value='before_company_adjustments';daily.el('publication-daily-basis').emit('change');assert.equal(daily.el('publication-daily-snapshot').value,'');assert.equal(daily.el('publication-preview-result').hidden,true);
 daily.el('publication-purpose').value='usage';daily.el('publication-purpose').emit('change');assert.equal(daily.el('publication-source').value,'monthly');assert.equal(daily.el('publication-daily-fields').hidden,true);
 // Reading B never borrows the left form's A recipient or its evidence.
 const context={agency_name:'代理乙',recipient_login:'recipient-b',valid_from:'1798000000',valid_until:'1798194224',valid:true};
 const currentItem={...item,month:'2026-12',basis:'current-calculation',as_of:'1798100000'};
 const b=await fixture(()=>ok({}),{principal_id:'principal-b',agency_id:'agency-b',purpose:'usage',month:'2026-12',item:currentItem,review_context:context,viewer_person:'reviewer'});
 b.el('publication-evidence').value='旧凭证';b.el('publication-review-id').value='a'.repeat(32);b.el('publication-review-form').emit('submit');await flush();
 assert.equal(b.el('publication-principal').value,'principal');assert.match(b.el('publication-review-context').textContent,/recipient-b.*principal-b/);
 assert.match(b.el('publication-review-context').textContent,/客户消费.*授权：.*北京时间/);assert.match(b.el('publication-review-text').textContent,/计算于.*2026.*不代表已覆盖整月/);
 assert.equal(b.el('publication-evidence').value,'');assert.equal(b.el('publication-verify').disabled,false);
 for(const override of [{review_context:{...context,valid:false}},{review_context:null},{review_context:{...context,recipient_login:''}},{review_context:{...context,valid_until:'1e9'}},{review_id:'b'.repeat(32)},{month:'2026-12',item:{...currentItem,as_of:''}},{month:'2026-12',item:{...currentItem,as_of:'1'}}]){
  const x=await fixture(()=>ok({}),{viewer_person:'reviewer',...override});
  x.el('publication-review-id').value='a'.repeat(32);x.el('publication-review-form').emit('submit');await flush();
  for(const action of ['verify','approve','publish'])assert.equal(x.el('publication-'+action).disabled,true);
 }
 let resolveReview;
 const delay=await fixture(()=>ok({}),{}, {readReview:()=>new Promise(resolve=>resolveReview=resolve)});
 delay.el('publication-review-id').value='a'.repeat(32);delay.el('publication-review-form').emit('submit');await flush();
 delay.el('publication-review-id').value='b'.repeat(32);delay.el('publication-review-id').emit('input');
 resolveReview(ok({review_id:'a'.repeat(32)}));await flush();
 assert.equal(delay.el('publication-review-result').hidden,true);assert.equal(delay.el('publication-review-context').textContent,'');
 const sources=['agency','agency-b'].flatMap(id=>['2026-11','2026-12'].map(month=>({source_ref:id+month,agency_id:id,agency_name:id==='agency'?'代理甲':'代理乙',month,basis:'fixed-close',version:'定稿第2版',can_import:true})));
 const scoped=await fixture(()=>ok({}),{}, {sources,agencies:[{id:'agency',name:'代理甲'},{id:'agency-b',name:'代理乙'}]});
 assert.equal(scoped.el('publication-source').children.length,2);assert(scoped.el('publication-source').children.every(n=>n.textContent.includes('代理甲')));
 // A purpose change within monthly views must preserve the selected month.
 // Rebuilding a select otherwise resets December to its first November option.
 scoped.el('publication-source').value='agency2026-12';
 for(const purpose of ['estimate','roster','usage']){
  scoped.el('publication-purpose').value=purpose;scoped.el('publication-purpose').emit('change');
  assert.equal(scoped.el('publication-source').value,'agency2026-12','purpose reset the selected month');
 }
 fill(scoped);scoped.el('publication-trial').value='e'.repeat(32);scoped.el('publication-agency').value='agency-b';scoped.el('publication-agency').emit('change');await flush();
 assert(scoped.el('publication-source').children.every(n=>n.value.startsWith('agency-b')));
 for(const id of ['trial','consent','alias','until'])assert.equal(scoped.el('publication-'+id).value,'');
 console.log(JSON.stringify({ok:true,scenarios:['read never publishes','external field preview','one in-flight review','self verify/approve disabled','publish requires approval','selection clears old review','unknown write locks mutations','retry exact key and payload','readonly actions hidden','leave ignores late commit and clears directory','estimate mandatory evidence','saved trial not client amount','evidence edit invalidates preview','switch purpose removes estimate-only fields']}));
})().catch(e=>{console.error(e);process.exitCode=1;});
