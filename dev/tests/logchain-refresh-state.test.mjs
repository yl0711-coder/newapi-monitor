import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
const js=readFileSync(new URL('../../monitor/logchain.js',import.meta.url),'utf8');
const html=readFileSync(new URL('../../monitor/page.html',import.meta.url),'utf8');
const flush=()=>new Promise(setImmediate);
test('governance evidence prefill does not query source on entry or focus',async()=>{
 const h=fixture({preset:'group_governance',request_id:'gg-request',channel_id:'3',model:'m',group:'g',date:'2026-11-10',from_time:'12:00',to_time:'12:00'});
 await h.activate();assert.equal(h.logs().length,0);assert.equal(h.lc.requiresManualQuery,true);assert.equal(h.lc.filters.request_id,'gg-request');
 await h.activate();assert.equal(h.logs().length,0);
});
class Element{
  value='';hidden=false;disabled=false;checked=false;innerHTML='';textContent='';handlers=new Map();dataset={};
  classList={toggle(){},add(){},remove(){}};
  addEventListener(name,fn){this.handlers.set(name,fn)}
  setAttribute(){} querySelector(){return null} querySelectorAll(){return []} focus(){} close(){} showModal(){}
  async emit(name,event={}){this.handlers.get(name)?.({preventDefault(){},...event});await flush()}
}
function fixture(navigation={},onDemandMinutes=0){
  const elements=new Map([...html.matchAll(/id="([^"]+)"/g)].map(m=>[m[1],new Element()]));
  elements.get('tab-logchain').dataset.logchainOnDemandMinutes=String(onDemandMinutes);
  const events=new Map(),timers=new Map(),requests=[];let timer=0,status='pending_delivery',listRows,holdList,failList=false,taskPayload={};
  const on=(name,fn)=>events.set(name,[...(events.get(name)||[]),fn]);
  const row={id:10,created_at:1792721400,type:5,request_id:'fixture-request',user_id:7,username:'fixture',channel_id:1,model_name:'fixture-model',content:'fixture'};
  const document={hidden:false,getElementById:id=>elements.get(id)||null,querySelector:()=>null,querySelectorAll:()=>[],addEventListener:on};
  const context=vm.createContext({window:{monitorNavigationContext:()=>navigation,addEventListener:on},document,URLSearchParams,AbortController,
    setTimeout(fn,delay){const id=++timer;timers.set(id,{fn,delay});return id},clearTimeout:id=>timers.delete(id),
    fetch:async(url,options={})=>{
      requests.push({url,options});let data={};
      if(url.startsWith('/logchain/requests')){
        if(holdList)await holdList;
        if(failList)return {ok:false,status:503,text:async()=>JSON.stringify({error:'列表暂不可用'})};
        const more=url.includes('before_id=');data={rows:listRows??[{...row,...(more?{id:9,created_at:1792721340}: {})}],has_more:!more,next_before_ts:row.created_at,next_before_id:10,
          generated_at:1792721600+requests.length,query_through_ts:1792721400,cloudwatch_enabled:true,coverage_complete:true};
      }else if(url==='/logchain/filters')data={groups:[],channels:[],domains:[]};
      else if(url==='/logchain/investigations')data={investigation_id:'fixture-task',poll_after_ms:800};
      else if(url.endsWith('/cancel'))data={status:'cancelled',source_status:[]};
      else data={status,source_status:[],summary:{conclusion:'保留的证据'},...taskPayload};
      return {ok:true,status:200,text:async()=>JSON.stringify(data),json:async()=>data};
    }});
  const end=js.lastIndexOf('})();');
  vm.runInContext(js.slice(0,end)+'\nglobalThis.testing={lc,load,render,diagnosticCopyText,loadCloudWatchEvidence,cancelCloudWatchInvestigation,STANDALONE_INVESTIGATION};\n'+js.slice(end),context);
  return {context,document,requests,...context.testing,el:id=>elements.get(id),
    logs:()=>requests.filter(r=>r.url.startsWith('/logchain/requests')),
    async activate(){context.window.logChainActivate();await flush()},
    deactivate(){context.window.logChainDeactivate()},
    async emit(name){for(const fn of events.get(name)||[])fn();await flush()},
    async tick(delay){for(const [id,t] of [...timers])if(t.delay===delay){timers.delete(id);t.fn()}await flush()},
    setTaskStatus:s=>{status=s},setTaskPayload:value=>{taskPayload=value},setRows:rows=>{listRows=rows},
    holdList:p=>{holdList=p},failList:value=>{failList=value}
  };
}

test('on-demand diagnosis only lists logs after explicit query, including after reentry',async()=>{
  const v=fixture({date:'2026-10-22',request_id:'fixture-request'},15);
  async function idleEvents(){
    await v.tick(30000);await v.emit('focus');
    v.document.hidden=true;await v.emit('visibilitychange');
    v.document.hidden=false;await v.emit('visibilitychange');
    v.deactivate();await v.activate();
  }
  await v.activate();await idleEvents();
  v.el('lcStream').value='true';await v.el('lcStream').emit('change');
  assert.equal(v.logs().length,0);
  await v.el('lcApply').emit('click');
  assert.equal(v.logs().length,1);
  assert.match(v.logs()[0].url,/request_id=fixture-request/);
  await idleEvents();
  assert.equal(v.logs().length,1,'a manual query must not enable automatic refresh');
  await v.el('lcReset').emit('click');
  assert.equal(v.logs().length,1);
  await v.el('lcApply').emit('click');
  const q=new URL(v.logs()[1].url,'http://fixture.test').searchParams;
  const from=Date.parse(`${q.get('from')}T${q.get('from_time')}:00+08:00`);
  const to=Date.parse(`${q.get('to')}T${q.get('to_time')}:00+08:00`);
  assert.equal((to-from)/60000+1,15);
  assert.equal(q.has('request_id'),false);
});

test('ordinary diagnosis refreshes on enter, timer, focus, visibility and return',async()=>{
  const v=fixture();await v.activate();assert.equal(v.logs().length,1);
  await v.tick(30000);assert.equal(v.logs().length,2);
  await v.emit('focus');assert.equal(v.logs().length,3);
  v.document.hidden=true;await v.emit('visibilitychange');await v.tick(30000);assert.equal(v.logs().length,3);
  v.document.hidden=false;await v.emit('visibilitychange');assert.equal(v.logs().length,4);
  v.deactivate();await v.activate();assert.equal(v.logs().length,5);
});

test('Token prefill blocks focus, visibility, timers, reactivation and filter changes until explicit query',async()=>{
  const v=fixture({preset:'token_local_review',user_id:'7',date:'2026-10-22'});
  await v.activate();await v.emit('focus');v.document.hidden=true;await v.emit('visibilitychange');v.document.hidden=false;await v.emit('visibilitychange');
  await v.tick(30000);v.deactivate();await v.activate();
  v.el('lcStream').value='true';await v.el('lcStream').emit('change');
  assert.equal(v.logs().length,0);
  await v.el('lcApply').emit('click');assert.equal(v.logs().length,1);
  assert.match(v.logs()[0].url,/from=2026-10-22&to=2026-10-22/);
  v.deactivate();await v.activate();assert.equal(v.logs().length,2,'submitted prefill can refresh on return');
  assert.match(v.logs()[1].url,/from=2026-10-22&to=2026-10-22/);
});

test('sidebar return with an empty hash context cannot release Token manual-query boundary',async()=>{
 const navigation={preset:'token_local_review',user_id:'7',date:'2026-10-22'};
 const v=fixture(navigation);await v.activate();v.deactivate();
 for(const key of Object.keys(navigation))delete navigation[key];
 await v.activate();await v.emit('focus');await v.emit('visibilitychange');await v.tick(30000);
 assert.equal(v.logs().length,0);assert.equal(v.lc.date,'2026-10-22');
 await v.el('lcApply').emit('click');assert.equal(v.logs().length,1);
});

test('pending_delivery survives multiple refresh periods, completion and subsequent same-query refresh',async()=>{
  const v=fixture();await v.activate();v.lc.expanded.add('10');await v.loadCloudWatchEvidence('10');await v.tick(800);
  assert.equal(v.lc.cwState.get('10').result.status,'pending_delivery');
  for(let i=0;i<4;i++){await v.tick(30000);await v.emit('focus')}
  assert.equal(v.logs().length,1);assert.equal(v.lc.cwState.get('10').investigationId,'fixture-task');
  await v.tick(60000);assert.equal(v.lc.cwState.get('10').loading,true);
  v.setTaskStatus('complete');await v.tick(60000);
  assert.equal(v.lc.cwState.get('10').loading,false);assert.equal(v.lc.cwState.get('10').result.status,'complete');
  v.lc.expanded.clear();await v.tick(30000);
  assert.equal(v.logs().length,2);assert.equal(v.lc.cwState.get('10').result.status,'complete');
});

test('active row task stays cancellable when a filter change is attempted, then accepts the filter',async()=>{
  const v=fixture();await v.activate();await v.loadCloudWatchEvidence('10');await v.tick(800);
  v.el('lcStream').value='true';await v.el('lcStream').emit('change');
  assert.equal(v.logs().length,1);assert.equal(v.lc.filters.stream,'');
  assert.match(v.el('lcError').innerHTML||v.el('lcError').textContent,/完成或取消/);
  await v.cancelCloudWatchInvestigation('10');assert.equal(v.lc.cwState.get('10').result.status,'cancelled');
  v.el('lcStream').value='true';await v.el('lcStream').emit('change');assert.equal(v.logs().length,2);
  assert.match(v.logs().at(-1).url,/stream=true/);assert.equal(v.lc.cwState.has('10'),false);
});

test('paging and expanded details suspend automatic replacement without changing date or cursors',async()=>{
  const v=fixture();await v.activate();await v.load(true);
  assert.deepEqual(Array.from(v.lc.rows,r=>r.id),[10,9]);
  const before=v.lc.date;await v.tick(30000);await v.emit('focus');assert.equal(v.logs().length,2);
  v.deactivate();await v.activate();assert.equal(v.logs().length,2);assert.equal(v.lc.date,before);
  await v.el('lcApply').emit('click');assert.equal(v.logs().length,3);assert.equal(v.lc.rows.length,1);
  v.lc.expanded.add('10');await v.tick(30000);assert.equal(v.logs().length,3);
  v.lc.expanded.clear();await v.tick(30000);assert.equal(v.logs().length,4);
});

test('same-query reload keeps the visible source row, expansion and completed evidence through failure and recovery',async()=>{
  const v=fixture();await v.activate();await v.load(true);
  const [retained,removed]=v.lc.rows;
  v.lc.expanded.add('10');v.lc.expanded.add('9');
  await v.loadCloudWatchEvidence('10');v.setTaskStatus('complete');await v.tick(800);
  const completed=v.lc.cwState.get('10');assert.equal(completed.result.status,'complete');
  v.lc.cwState.set('9',{loading:false});v.lc.cwState.set(v.STANDALONE_INVESTIGATION,{loading:false});
  const cloudCreates=()=>v.requests.filter(r=>r.url==='/logchain/investigations'&&r.options.method==='POST').length;
  assert.equal(cloudCreates(),1);
  v.failList(true);await v.el('lcApply').emit('click');
  assert.match(v.el('lcError').innerHTML,/列表暂不可用/);assert.equal(v.lc.rows.length,2);
  assert.equal(v.lc.paged,true);assert.equal(v.lc.cwState.get('10'),completed);
  let finish;v.holdList(new Promise(resolve=>{finish=resolve}));v.failList(false);
  v.setRows([{...removed,id:11},retained]);await v.el('lcApply').emit('click');
  assert.ok(v.lc.loading);assert.ok(v.lc.expanded.has('10'));assert.match(v.el('lcTableBody').innerHTML,/id="lc-detail-10"/);
  finish();await flush();
  assert.equal(v.lc.paged,false);assert.deepEqual(Array.from(v.lc.rows,r=>r.id),[11,10]);
  assert.deepEqual(Array.from(v.lc.expanded),['10']);assert.equal(v.lc.cwState.get('10'),completed);
  assert.equal(v.lc.cwState.has('9'),false);assert.ok(v.lc.cwState.has(v.STANDALONE_INVESTIGATION));
  assert.equal(cloudCreates(),1);
});

test('a reused row ID after same-query refresh cannot inherit expansion or attribution',async()=>{
  for(const change of [{user_id:9},{request_id:'other-root'},{created_at:1},{diagnostic_ref:'other-ref'},{diagnostic_facts:{fields:{attempt_id:{value:'other-attempt'}}}}]){
    const v=fixture();await v.activate();
    const row=v.lc.rows[0];row.diagnostic_facts={fields:{attempt_id:{value:'first-attempt'}}};
    v.lc.expanded.add('10');v.lc.cwState.set('10',{loading:false,result:{summary:{conclusion:'过期'}}});
    v.setRows([{...row,...change}]);await v.el('lcApply').emit('click');
    assert.equal(v.lc.expanded.size,0);assert.equal(v.lc.cwState.has('10'),false);
    assert.doesNotMatch(v.el('lcTableBody').innerHTML,/lc-detail-10|过期/);
  }
});

const reviewFixture=process.env.LOGCHAIN_STALE_DIAGNOSIS_FIXTURE?
 JSON.parse(readFileSync(process.env.LOGCHAIN_STALE_DIAGNOSIS_FIXTURE,'utf8')):{
   old_task:{channel_id:1,cause_known:true,responsibility:'upstream',diagnostic_version:'101'},
   cases:[{name:'different_channel_invalidates_input_fingerprint',latest_list:{channel_id:2,cause_known:false,responsibility:'unknown',diagnostic_version:null}},
     {name:'same_source_row_expired_publication_omitted',latest_list:{channel_id:1,cause_known:false,responsibility:'unknown',diagnostic_version:null}}]};

for(const scenario of reviewFixture.cases){
  test('authoritative list wins over task history: '+scenario.name,async()=>{
    const v=fixture(),old=reviewFixture.old_task,fresh=scenario.latest_list;
    const base={id:12,request_id:'fixture-bound-root',user_id:7,created_at:1792721400,type:5,diagnostic_ref:'fixture-ref'};
    const reason=state=>state.cause_known?'上次任务确认上游失败':'本次后端判定责任待查';
    const diagnosis=state=>({cause_known:state.cause_known,reason:reason(state),responsibility_code:state.responsibility,
      responsibility:state.cause_known?'上游':'待查',evidence_level:state.cause_known?'exact':'unavailable'});
    const latest={...base,channel_id:fresh.channel_id,diagnosis:diagnosis(fresh)};
    const data={ref:base.diagnostic_ref,diagnosis:diagnosis(old),diagnostic_version:old.diagnostic_version};
    v.setRows([{...latest,channel_id:old.channel_id}]);await v.activate();
    v.lc.expanded.add('12');v.setTaskPayload({investigation_id:'fixture-task',request_diagnoses:[data]});
    v.setTaskStatus('complete');await v.loadCloudWatchEvidence('12');await v.tick(800);
    assert.equal(v.lc.rows[0].diagnostic_version,old.diagnostic_version);
    const cloudPosts=()=>v.requests.filter(r=>r.url==='/logchain/investigations'&&r.options.method==='POST').length;
    const count=cloudPosts();assert.equal(count,1);
    v.setRows([latest]);await v.el('lcApply').emit('click');v.render();
    const row=v.lc.rows[0];
    assert.equal(row.channel_id,fresh.channel_id);assert.equal(row.diagnosis.cause_known,fresh.cause_known);
    assert.equal(row.diagnosis.responsibility_code,fresh.responsibility);assert.equal(row.diagnostic_version??null,fresh.diagnostic_version);
    assert.ok(v.lc.expanded.has('12'));assert.equal(v.lc.cwState.get('12').result.investigation_id,'fixture-task');
    assert.equal(v.lc.cwState.get('12').result.request_diagnoses[0].diagnosis.reason,reason(old));
    assert.ok(v.el('lcTableBody').innerHTML.includes(reason(fresh)));
    const html=v.el('lcTableBody').innerHTML,historical=html.indexOf('查看历史任务与当时证据');
    assert.ok(historical>0);assert.ok(html.slice(historical).includes('任务当时的结论：'+reason(old)));
    assert.ok(!html.slice(0,historical).includes(reason(old)));
    assert.match(v.diagnosticCopyText(row),/责任方：待查\n/);assert.doesNotMatch(v.diagnosticCopyText(row),/上次任务确认上游失败/);
    assert.equal(cloudPosts(),count);
  });
}

test('a poll from the previous list may finish as history after an in-flight refresh replaced the submitted row',async()=>{
  const v=fixture();await v.activate();
  const current={...v.lc.rows[0],diagnostic_ref:'fixture-ref',channel_id:2,diagnosis:{cause_known:false,reason:'渠道更正后待查'}};
  const old={ref:'fixture-ref',diagnostic_version:'101',diagnosis:{cause_known:true,reason:'旧渠道确认上游'}};
  v.lc.rows[0].diagnostic_ref=current.diagnostic_ref;
  let release;v.holdList(new Promise(resolve=>{release=resolve}));
  const reload=v.load(false,true);
  v.lc.expanded.add('10');v.setTaskPayload({request_diagnoses:[old]});v.setTaskStatus('complete');
  await v.loadCloudWatchEvidence('10');
  v.setRows([current]);release();await reload;await v.tick(800);
  assert.equal(v.lc.cwState.get('10').result.status,'complete');
  assert.equal(v.lc.rows[0].diagnostic_version,undefined);assert.equal(v.lc.rows[0].diagnosis.reason,'渠道更正后待查');
  assert.doesNotMatch(v.diagnosticCopyText(v.lc.rows[0]),/旧渠道确认上游/);
  v.setTaskPayload({request_diagnoses:[{...old,diagnostic_version:'102',diagnosis:{cause_known:true,reason:'更正后新取证'}}]});
  await v.loadCloudWatchEvidence('10');await v.tick(800);
  assert.equal(v.lc.rows[0].diagnostic_version,'102');assert.match(v.diagnosticCopyText(v.lc.rows[0]),/更正后新取证/);
});

test('leaving a page preserves independent task identity and evidence while clearing sensitive inputs',async()=>{
  const v=fixture();await v.activate();
  const saved={seq:3,loading:true,investigationId:'standalone',result:{status:'pending_delivery'}};
  v.lc.cwState.set(v.STANDALONE_INVESTIGATION,saved);v.el('lcInvestigationRequestID').value='sensitive';
  v.deactivate();assert.equal(v.el('lcInvestigationRequestID').value,'');assert.equal(v.lc.cwState.get(v.STANDALONE_INVESTIGATION),saved);
  await v.activate();assert.equal(v.lc.cwState.get(v.STANDALONE_INVESTIGATION),saved);assert.equal(v.logs().length,1);
});
