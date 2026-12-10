import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
const source=fs.readFileSync(new URL('../../monitor/logchain.js',import.meta.url),'utf8');
function view(){
  const elements=new Map(['lcDetailTh','lcDetailThSub'].map(x=>[x,{textContent:''}]));
  const ctx=vm.createContext({window:{},document:{getElementById:x=>elements.get(x)||null,querySelector:()=>null},URLSearchParams,AbortController,setTimeout,clearTimeout});
  const end=source.lastIndexOf('})();');
  vm.runInContext(source.slice(0,end)+'\nglobalThis.api={lc,syncDetailHeader,contentCell,faultCell,rowHTML,detailHTML,cloudWatchBlockBody,applyInvestigationDiagnoses,requestAttempts,diagnosticCopyText,radiusReasonsHTML};\n'+source.slice(end),ctx);
  return {...ctx.api,elements};
}
const diagnosis={rule_id:'LC-140',version:'2026-11-08.1',document_lines:[221],reason:'请求的 thinking 参数与模型要求不兼容，需要 adaptive',responsibility:'客户侧',responsible_parties:['downstream'],cause_known:true,error_layer:'上游响应',action:'客户端改 adaptive',action_owners:['downstream'],basis:'原始行 221：requires adaptive thinking',missing:[{field:'error_param',reason:'原日志未记录',record_at:'客户端校验层记录字段路径'}]};
function row(){return {id:10,request_id:'request-a',created_at:1794000000,type:5,content:'status_code=502, Relay upstream error: future-model requires adaptive thinking',fault:'downstream',fault_reason:diagnosis.reason,diagnosis,anomaly_tags:[],diagnostic_facts:{fields:{current_channel_host:{value:'example.test',source:'channel_snaps',observed_at:1794000500,scope:'current_config'}}}}}

test('stream failure, pure disconnect and observed stage timeout retain their own facts in row, details and copy',()=>{
 const v=view();
 const base={id:3,type:2,created_at:1794000000,end_reason:'client_gone',use_time_known:true};
 const cases=[
   [{...base,use_time:2,completion_tokens:17,anomaly_tags:['response_failed'],protocol_facts:{response_status:'failed',terminal_event_type:'response.failed'}},
     {'总耗时':'2s','输出 tokens':'17','协议结果':'failed','终止事件':'response.failed','取消来源':'未记录'},/等待超过 3 秒|日志零输出|上游超时/],
   [{...base,use_time:20,completion_tokens:0,anomaly_tags:['client_gone']},
     {'总耗时':'20s','输出 tokens':'0','取消来源':'未记录'},/上游超时|stream_idle_timeout|流内失败/],
   [{...base,use_time:21,completion_tokens:4,end_reason:'timeout',anomaly_tags:['stream'],
     protocol_facts:{failure_stage:'after_first_content',transport_error:'stream_idle_timeout',cancel_source:'platform'}},
     {'总耗时':'21s','输出 tokens':'4','失败阶段':'after_first_content','传输错误':'stream_idle_timeout','取消来源':'platform'},/日志零输出|client_gone/]
 ];
 for(const [r,expected,forbidden] of cases){
   const inline=v.rowHTML(r),detail=v.detailHTML(r,'3'),copied=v.diagnosticCopyText(r);
   for(const [label,value] of Object.entries(expected)){
     assert.ok(inline.includes(label+'：'+value),inline);
     assert.ok(detail.includes(label+'</span><b>'+value+'</b>'),label);
     assert.ok(copied.split('\n').includes(label+'：'+value),label);
   }
   assert.doesNotMatch(inline,forbidden);
 }
 const unknown={...base,use_time:0,use_time_known:false,anomaly_tags:['client_gone']};
 assert.match(v.rowHTML(unknown),/总耗时：未记录 · 输出 tokens：未记录/);
 assert.doesNotMatch(v.rowHTML(unknown),/日志零输出/);
 assert.match(v.rowHTML({...unknown,use_time_known:true,completion_tokens:0}),/总耗时：0s · 输出 tokens：0/);
});

test('scope descriptions distinguish a normal output limit from an independent anomaly',()=>{
 const html=fs.readFileSync(new URL('../../monitor/page.html',import.meta.url),'utf8');
 const title=scope=>html.match(new RegExp('data-lc-scope="'+scope+'"[^>]*title="([^"]+)"'))[1];
 for(const item of ['流内失败','响应未完成','模型拒绝','消费异常'])assert.ok(title('anomaly_all').includes(item));
 assert.match(title('response_incomplete'),/正常输出上限.+独立异常/);
 assert.match(title('client_gone'),/已有输出.+其他异常/);
});

test('impact radius uses the same protocol reason vocabulary as rows and details',()=>{
 const v=view();
 const html=v.radiusReasonsHTML({reasons:{items:[
   {reason:'response_failed',count:1,customers:1,channels:1},
   {reason:'protocol_incomplete',count:1,customers:1,channels:1},
   {reason:'model_refusal',count:1,customers:1,channels:1},
   {reason:'incomplete_output_limit',count:1,customers:1,channels:1}
 ]}},false);
 for(const label of ['流内失败','响应未完成','模型拒绝','正常输出上限'])assert.match(html,new RegExp(label));
 for(const raw of ['response_failed','protocol_incomplete','model_refusal','incomplete_output_limit'])assert.doesNotMatch(html,new RegExp(raw));
});

test('a fault class does not assign an owner in the list, details or copied diagnosis',()=>{
 const v=view();
 for(const [fault_class,label,owner,cause_known,reason,shown,forbidden] of [
   ['transport_timeout','传输超时','insufficient_evidence',false,'同次尝试记录传输超时','同次尝试记录传输超时',/上游响应超时/],
   ['rate_limit_capacity','限流或容量','platform',true,'上游并发／限流限制','平台限流',/上游限流|上游并发／限流限制/],
   ['rate_limit_capacity','限流或容量','platform',true,'','平台限流',/上游限流/],
   ['rate_limit_capacity','限流或容量','platform',true,'平台限流：账号并发数达到 8','平台限流：账号并发数达到 8',/上游限流/],
   ['rate_limit_capacity','限流或容量','upstream',true,'上游限流','上游限流',/平台限流/],
   ['rate_limit_capacity','限流或容量','insufficient_evidence',false,'限制类型和来源尚待补证','限制类型和来源尚待补证',/上游限流|平台限流/],
   ['auth_quota_account','账号额度','insufficient_evidence',false,'额度所属账号待核对','额度所属账号待核对',/上游账号余额或额度/]
 ]){
   const responsibility={insufficient_evidence:'证据不足，责任待判',platform:'平台',upstream:'上游'}[owner];
   const evidence_level=cause_known?'exact':'unavailable';
   const variant=fault_class==='rate_limit_capacity'&&cause_known?'rate_limit':undefined;
   const r={id:37,request_id:'fixture-root',channel_id:1,created_at:1794000000,type:5,
     diagnostic_facts:{fields:{attempt_id:{value:'fixture-attempt'}}},fault_reason:reason,
     fault_evidence:{fault_class,evidence_level,responsibility:owner,reason,variant},
     diagnosis:{cause_known,responsibility_code:owner,responsibility,reason,fault_class,evidence_level,variant}};
   for(const entry of [r,{...r,diagnosis:undefined},{...r,fault_evidence:undefined}]){
     const outputs=[v.rowHTML(entry),v.detailHTML(entry,'37'),v.diagnosticCopyText(entry)];
     for(const output of outputs){
       for(const term of [label,responsibility,shown])assert.ok(output.includes(term),term);
       assert.doesNotMatch(output,forbidden);
     }
     v.lc.rows=[entry];
     v.lc.cwState.set('37',{result:{source_status:[],summary:{classification:'request_diagnosis'}}});
     const task=v.cloudWatchBlockBody('37');
     assert.ok(task.includes(shown)&&task.includes(responsibility));
     assert.doesNotMatch(task,forbidden);
   }
 }
});

test('402 account evidence keeps quota meaning and account ownership across surfaces',()=>{
 const v=view();
 const cases=[
   {code:'insufficient_user_quota',owner:'platform',reason:'上游账号余额不足',want:'上游报告我方账号额度不足'},
   {code:'account_quota_exceeded',owner:'platform',reason:'上游账号余额不足',want:'上游报告我方账号额度超限'},
   {code:'account_quota_exceeded',owner:'upstream',reason:'上游账号额度超限',want:'上游账号额度超限'},
   {code:'insufficient_balance',owner:'upstream',reason:'上游账号余额不足',want:'上游账号余额不足'}
 ];
 for(const tc of cases){
   const r={id:38,request_id:'quota-'+tc.code,channel_id:7,created_at:1794000000,
    fault:'ours',fault_reason:tc.reason,
    fault_evidence:{fault_class:'auth_quota_account',evidence_level:'exact',responsibility:tc.owner,error_code:tc.code,reason:tc.reason},
    diagnosis:{cause_known:true,fault_class:'auth_quota_account',responsibility_code:tc.owner,responsibility:tc.owner==='platform'?'平台':'上游',error_code:tc.code,reason:tc.reason,evidence_level:'exact'},
    diagnostic_facts:{fields:{upstream_error_code:{value:tc.code}}}};
   for(const output of [v.rowHTML(r),v.detailHTML(r,'38'),v.diagnosticCopyText(r)]){
    assert.ok(output.includes(tc.want),`${tc.code} ${tc.owner}`);
    if(tc.owner==='platform')assert.doesNotMatch(output,/上游账号余额不足/);
   }
 }
});

test('admin details and copy preserve SQL NULL from observed zero quota',()=>{
 const v=view();
 const missing={...row(),type:2,quota_present:false,cost_usd:0};
 const zero={...row(),type:2,quota:0,quota_present:true,cost_usd:0};
 const charged={...row(),type:2,quota:651021,quota_present:true,cost_usd:1.302042};
 const missingOutputs=[v.detailHTML(missing,'38'),v.diagnosticCopyText(missing)];
 assert.match(missingOutputs[0],/<span[^>]*>Quota<\/span><b>未记录<\/b>/);
 assert.match(missingOutputs[1],/Quota：未记录/);
 for(const output of missingOutputs){
   assert.doesNotMatch(output,/Quota：0/);
 }
 for(const [entry,want] of [[zero,'0'],[charged,'651,021']]){
   const output=v.detailHTML(entry,'38')+'\n'+v.diagnosticCopyText(entry);
   assert.match(output,new RegExp(`Quota[^\\n]*${want.replace(',','\\,')}`));
 }
});

test('recorded protocol failure remains visible when attribution evidence is truncated',()=>{
 const v=view(),r={...row(),protocol_facts:{response_status:'failed'},anomaly_tags:['response_failed']};
 const assertRecorded=entry=>{
   assert.ok(v.rowHTML(entry).includes('流内失败'));
   const detail=v.detailHTML(entry,String(entry.id)),copied=v.diagnosticCopyText(entry);
   assert.match(detail,/协议结果<\/span><b>failed/);
   assert.match(detail,/归因证据截断<\/span><b>是/);
   assert.ok(copied.includes('协议结果：failed')&&copied.includes('归因证据截断：是'));
 };
 for(const truncated of [{diagnostic_facts:{truncated:true}},{fault_evidence:{error_truncated:true}},{diagnosis:{error_truncated:true}}]){
   assertRecorded({...r,...truncated});
 }
 assert.doesNotMatch(v.diagnosticCopyText(r),/归因证据截断/);
 assert.doesNotMatch(v.detailHTML(r,String(r.id)),/归因证据截断/);
 if(process.env.LOGCHAIN_PROTOCOL_REPLAY_ROW_FILE){
   const fromQuery=JSON.parse(fs.readFileSync(process.env.LOGCHAIN_PROTOCOL_REPLAY_ROW_FILE,'utf8'));
   assert.equal(fromQuery.request_id,'fixture-root');
   assert.equal(fromQuery.diagnostic_facts.truncated,true);
   assertRecorded(fromQuery);
 }
});

test('attempt count requires an explicit ID and does not merge same-second retries',()=>{
 const v=view();
 const make=(id,at)=>({...row(),created_at:at,channel_id:4,diagnostic_facts:{fields:{attempt_id:{value:id}}}});
 const g={rows:[make('a',12),make('b',12),make('a',13),make('',12),{...make('c',14),diagnostic_conflict:true}]};
 assert.deepEqual({...v.requestAttempts(g)},{count:2,unbound:2});
 assert.deepEqual({...v.requestAttempts({...g,unlinkable:true})},{count:0,unbound:5});
});

test('conflicting supplement removes the previous upstream identity from copy and details',()=>{
 const v=view(),r=row();r.diagnostic_ref='ref';r.protocol_facts={upstream_request_id:'stale-provider-id'};v.lc.rows=[r];
 v.applyInvestigationDiagnoses({request_diagnoses:[{ref:'ref',diagnosis:{...diagnosis,cause_known:false},protocol_facts:{conflict:true},diagnostic_conflict:true}]});
 assert.equal(r.protocol_facts.upstream_request_id,undefined);
 assert.doesNotMatch(v.diagnosticCopyText(r),/stale-provider-id/);
 assert.doesNotMatch(v.detailHTML(r,'10'),/stale-provider-id/);
});

test('ordinary admin details and copy retain the three verified ids after a versioned correction',()=>{
 const v=view(),r=row();
 const ids=['root-SENTINEL-731','attempt-SENTINEL-852','provider-SENTINEL-963'];
 r.request_id=ids[0];r.diagnostic_ref='safe-row-ref';
 r.diagnostic_facts.fields.attempt_id={value:ids[1],scope:'request'};
 r.protocol_facts={upstream_request_id:ids[2]};v.lc.rows=[r];
 v.applyInvestigationDiagnoses({schema_version:'observability.v1',request_diagnoses:[{ref:r.diagnostic_ref,diagnosis,diagnostic_facts:{fields:{}},protocol_facts:{}}]});
 for(const id of ids) {
   assert.ok(v.detailHTML(r,'10').includes(id),id);
   assert.ok(v.diagnosticCopyText(r).includes(id),id);
 }
});

test('detail renders separately recorded application error and conflict fields',()=>{
 const v=view(),r=row();
 r.protocol_facts={upstream_error_recorded:true,upstream_error_code:'response_reset',upstream_error_type:'transport',attempt_conflict:true,identity_conflict:true,conflict:true};
 const html=v.detailHTML(r,'10');
 for(const label of ['同次尝试的上游错误','上游错误码','response_reset','上游错误类型','transport','尝试冲突','请求身份冲突'])assert.ok(html.includes(label),label);
 assert.match(v.diagnosticCopyText(r),/错误码：response_reset/);
});

test('a legacy HTTP response_status cannot fill a missing protocol outcome',()=>{
 const v=view();
 for(const r of [{...row(),response_status:200},{...row(),protocol_facts:{response_status:'200'}}]){
  assert.doesNotMatch(v.detailHTML(r,'10'),/协议结果<\/span><b>200/);
  assert.match(v.diagnosticCopyText(r),/协议结果：未记录/);
 }
});
test('copy and details keep the root ingress, supplier headers and error payload separate on a filtered retry',()=>{
 const v=view();
 for(const [header,want] of [['200','200'],['','未记录'],['502','502']]){
  const r={...row(),type:2,channel_id:1,diagnosis:{...diagnosis,reason:'流内失败'},request_id:'retried-root',anomaly_tags:['response_failed'],
   protocol_facts:{protocol_result:'failed',upstream_http_status:header,upstream_error_status:502,root_edge_http_status:'200',root_newapi_http_status:'200'},
   edge_evidence_verified:true,edge_evidence:{status:200,upstream_status:200,upstream_attempts:1}};
  const copy=v.diagnosticCopyText(r),html=v.detailHTML(r,'10');
  for(const [label,value] of [['入口 HTTP','未记录'],['NewAPI 对入口 HTTP','未记录'],['上游 HTTP',want],['根请求入口 HTTP（Nginx）','200'],['根请求 NewAPI 对入口 HTTP（Nginx）','200'],['错误对象状态','502'],['协议结果','failed']]){
   assert.ok(copy.split('\n').includes(label+'：'+value),label);
   assert.ok(html.includes(label+'</span><b>'+value+'</b>'),label);
  }
 }
});
test('all customer troubleshooting scopes keep error cause header',()=>{
 const v=view();for(const scope of ['error','stream','client_gone','billing','anomaly_all','err_anom','all']){v.lc.scope=scope;v.syncDetailHeader();assert.equal(v.elements.get('lcDetailTh').textContent,'错误原因')}
});
test('root 499 is labelled as ingress context across filter, pagination, detail, copy and supplemental refresh',()=>{
 const v=view();
 const make=(id,attempt,protocol)=>({...row(),id,type:2,request_id:'root-retry',diagnostic_ref:'ref-'+id,
   diagnostic_facts:{fields:{attempt_id:{value:attempt}}},protocol_facts:{protocol_result:protocol,root_edge_http_status:'499',root_newapi_http_status:'200'},
   root_edge_evidence:{status:499,upstream_status:200,upstream_attempts:1},edge_evidence_mode:'verified',
   diagnosis:{...diagnosis,reason:protocol==='failed'?'响应协议明确报告 failed':'completed',cause_known:false},
   anomaly_tags:protocol==='failed'?['response_failed']:[]});
 const failed=make(10,'first','failed'),completed=make(11,'second','completed');
 for(const [scope,rows,more] of [['all',[failed,completed],false],['response_failed',[failed],false],['all',[failed],true]]){
   v.lc.scope=scope;v.lc.rows=rows;v.lc.hasMore=more;
   v.applyInvestigationDiagnoses({request_diagnoses:[{ref:failed.diagnostic_ref,diagnosis:failed.diagnosis,protocol_facts:failed.protocol_facts}]});
   assert.match(v.rowHTML(failed),/流内失败/);
   const detail=v.detailHTML(failed,'10'),copy=v.diagnosticCopyText(failed);
   assert.match(detail,/根请求入口 HTTP（Nginx）<\/span><b>499/);
   assert.match(copy,/根请求入口 HTTP（Nginx）：499/);
   assert.match(copy,/入口 HTTP：未记录/);
   assert.match(copy,/协议结果：failed/);
   assert.doesNotMatch(copy,/同时记录连接断开与平台取消/);
 }
});

test('persisted diagnosis versions reject same-second late replies and accept proven conflicts',()=>{
 const v=view(),r=row();r.diagnostic_ref='bound';r.diagnostic_saved_at=1794000000;r.diagnostic_version='1794000000000000002';v.lc.rows=[r];
 v.applyInvestigationDiagnoses({request_diagnoses:[{...row(),ref:'bound',diagnostic_saved_at:r.diagnostic_saved_at,diagnostic_version:'1794000000000000001',diagnosis:{...diagnosis,reason:'older'}}]});
 assert.equal(r.diagnosis.reason,diagnosis.reason);
 v.applyInvestigationDiagnoses({request_diagnoses:[{...row(),ref:'bound',diagnostic_saved_at:r.diagnostic_saved_at,diagnostic_version:'1794000000000000003',diagnostic_conflict:true,diagnosis:{...diagnosis,cause_known:false,reason:'同次尝试身份存在冲突'}}]});
 assert.equal(r.diagnosis.reason,'同次尝试身份存在冲突');assert.equal(r.diagnostic_version,'1794000000000000003');
 v.applyInvestigationDiagnoses({request_diagnoses:[{...row(),ref:'bound',diagnostic_saved_at:r.diagnostic_saved_at,diagnostic_version:'1794000000000000002'}]});
 assert.equal(r.diagnosis.reason,'同次尝试身份存在冲突');
});
test('specific Chinese reason and documented responsibility replace raw primary columns',()=>{
 const v=view(),r=row();assert.match(v.contentCell(r),/thinking 参数/);assert.doesNotMatch(v.contentCell(r),/Relay upstream/);assert.match(v.faultCell(r),/客户侧/);assert.doesNotMatch(v.faultCell(r),/推断/);
 const html=v.detailHTML(r,'10');for(const term of ['处理建议','客户端改 adaptive','判定依据','待补','当前配置','请求当时','status_code=502'])assert.ok(html.includes(term),term);
 r.diagnosis={...diagnosis,responsibility:'待查'};assert.match(v.faultCell(r),/原因已明确/);assert.match(v.faultCell(r),/责任方待查/);
});
test('protocol facts stay separate from HTTP status and render the recorded evidence',()=>{
 const v=view(),r=row();
 r.upstream_status_code=200;
 r.anomaly_tags=['response_failed'];
 r.protocol_facts={response_status:'failed',terminal_event_type:'response.failed',stream_end_reason:'eof',layer_statuses:'edge=200;newapi=200',response_status_source:'newapi',received_response_headers:true,received_first_event:true,received_first_content:true,produced_content:true,upstream_request_id:'provider-1'};
 const html=v.detailHTML(r,'10');
 for(const term of ['协议结果','failed','终止事件','response.failed','分层 HTTP 状态','edge=200;newapi=200','状态记录来源','newapi','已收到响应头','已收到首个内容','上游 Request ID','provider-1'])assert.ok(html.includes(term),term);
 assert.doesNotMatch(html,/HTTP 500/);
});
test('unified fault evidence survives list detail and refresh before and after supplementation',()=>{
  const v=view(),r=row();
  r.fault_evidence={schema_version:'observability.v1',rule_version:'2026-11-25.1',fault_class:'upstream_5xx',evidence_level:'correlated',responsibility:'upstream',reason:'已确认上游 503',missing:['attempt_id']};
  v.lc.rows=[r];
  assert.match(v.faultCell(r),/上游 5xx/);assert.match(v.faultCell(r),/关联证据/);
  assert.match(v.detailHTML(r,'10'),/统一故障类别/);assert.match(v.detailHTML(r,'10'),/统一证据等级/);assert.match(v.detailHTML(r,'10'),/统一待补：attempt_id/);
  r.diagnostic_ref='request-a';
  const updated={...row(),ref:'request-a',fault_evidence:{...r.fault_evidence,fault_class:'transport_timeout',evidence_level:'exact',missing:[]},diagnosis:{...diagnosis,fault_class:'transport_timeout',evidence_level:'exact',responsibility_code:'upstream'}};
  v.applyInvestigationDiagnoses({request_diagnoses:[updated]});
  assert.equal(r.fault_evidence.fault_class,'transport_timeout');assert.equal(r.fault_evidence.evidence_level,'exact');
  assert.match(v.faultCell(r),/传输超时/);assert.match(v.faultCell(r),/精确证据/);
});
test('evidence refresh updates only the same source log and preserves filters and expansion',()=>{
 const v=view(),r=row();r.diagnosis={...diagnosis,cause_known:false,reason:'请求被拒绝'};v.lc.rows=[r,{...row(),id:11}];v.lc.expanded.add('10');v.lc.scope='error';
 v.applyInvestigationDiagnoses({requests:[row(),{...row(),id:11,request_id:'unrelated',diagnosis:{...diagnosis,reason:'wrong'}}]});
 assert.equal(r.diagnosis.reason,diagnosis.reason);assert.notEqual(v.lc.rows[1].diagnosis.reason,'wrong');assert.ok(v.lc.expanded.has('10'));assert.equal(v.lc.scope,'error');
 v.applyInvestigationDiagnoses({status:'failed'});assert.equal(r.diagnosis.reason,diagnosis.reason);
 v.applyInvestigationDiagnoses({requests:[{...row(),diagnosis:{...diagnosis,cause_known:false,reason:'unknown'}}]});assert.equal(r.diagnosis.reason,diagnosis.reason);
});
test('full chain retains parameter cause instead of generic downstream disconnect',()=>{
 const v=view();v.lc.rows=[row()];v.lc.cwState.set('10',{result:{requests:[row()],source_status:[],summary:{classification:'downstream_disconnect',conclusion:'下游断连'},observability:{schema_version:'observability.v1',summary:{fault_class:'client_gone',evidence_level:'exact',conclusion:'下游断连'},events:[]}}});
 const html=v.cloudWatchBlockBody('10');assert.match(html,/thinking 参数/);assert.match(html,/客户侧/);assert.doesNotMatch(html,/<b>下游断连<\/b>/);
});

test('versioned investigation updates by opaque row and request identity without raw SQL rows',()=>{
 const v=view(),r=row();r.diagnostic_ref='bound-row-request';r.diagnosis={...diagnosis,cause_known:false,reason:'请求失败，原因未透出'};v.lc.rows=[r,{...row(),id:11,diagnostic_ref:'different-attempt'}];
 v.applyInvestigationDiagnoses({schema_version:'observability.v1',requests:null,request_diagnoses:[{...row(),ref:'bound-row-request'}]});
 assert.equal(r.diagnosis.reason,diagnosis.reason);
 v.applyInvestigationDiagnoses({request_diagnoses:[{...row(),ref:'unrelated',diagnosis:{...diagnosis,reason:'wrong'}}]});
 assert.equal(r.diagnosis.reason,diagnosis.reason);
});

test('actual channel path is identical in list, detail and full-chain summary',()=>{
 for(const path of ['/v1/alpha/search','/v1/responses','/custom/chat/completions']){
  const v=view(),r=row();r.diagnosis={...diagnosis,rule_id:'LC-119',reason:'通道不支持 '+path,responsibility:'平台侧/上游'};r.fault_reason=r.diagnosis.reason;
  v.lc.rows=[r];v.lc.cwState.set('10',{result:{requests:[r],source_status:[],summary:{classification:'request_diagnosis',diagnosis:r.diagnosis,conclusion:r.diagnosis.reason}}});
  for(const html of [v.contentCell(r),v.detailHTML(r,'10'),v.cloudWatchBlockBody('10')]){
   assert.ok(html.includes('通道不支持 '+path));if(path!='/v1/alpha/search')assert.ok(!html.includes('/v1/alpha/search'));
  }
 }
});

test('request identities retain attribution, conflict, source and escaping in details',()=>{
 const v=view(),r=row();r.diagnostic_facts.request_ids=[
  {value:'relay-1',owner:'upstream_relay',status:'bound',source:'logs:content',observed_at:1794000000,attempt_id:'try-b'},
  {value:'<script>bad</script>',owner:'unknown',status:'unattributed',source:'logs:other',reason:'需补归属'},
  {value:'provider-2',owner:'model_provider',status:'retry_conflict',source:'cloudwatch:newapi',reason:'其他请求尝试'}];
 r.diagnostic_facts.request_ids_truncated=true;
 for(const diagnosis of [r.diagnosis,null]){
  const html=v.detailHTML({...r,diagnosis},'10');
  for(const text of ['relay-1','上游中转','模型商','归属待确认','请求尝试冲突','try-b','logs:content','不能证明唯一性'])assert.ok(html.includes(text),text);
  assert.ok(html.includes('&lt;script&gt;bad&lt;/script&gt;'));assert.ok(!html.includes('<script>bad'));
 }
});

test('specific code correction propagates without resetting list state',()=>{
 for(const reason of ['客户请求中的数组长度超限','上游 HTTP/2 流错误']){
  const v=view(),r=row();r.diagnostic_ref='attempt-a';r.diagnosis={...diagnosis,cause_known:false,reason:'请求失败'};v.lc.rows=[r];v.lc.expanded.add('10');v.lc.scope='err_anom';
  const updated={...row(),ref:'attempt-a',fault_reason:reason,diagnosis:{...diagnosis,reason}};
  v.applyInvestigationDiagnoses({request_diagnoses:[updated]});v.lc.cwState.set('10',{result:{request_diagnoses:[updated],source_status:[],summary:{classification:'request_diagnosis'}}});
  for(const html of [v.contentCell(r),v.detailHTML(r,'10'),v.cloudWatchBlockBody('10')])assert.ok(html.includes(reason));
  assert.ok(v.lc.expanded.has('10'));assert.equal(v.lc.scope,'err_anom');
 }
});

test('supplement outcomes remain distinct per source in detail and full chain',()=>{
 const v=view(),r=row();
 r.diagnosis={...diagnosis,missing:[{field:'connect_ms',reason:'耗时待补',status:'source_query_timeout',sources:['nginx','newapi'],source_results:{nginx:'not_recorded_in_queried_evidence',newapi:'source_query_timeout'},record_at:'应用转发层记录 connect_ms',available_from:'Monitor 保留来源缺项 <script>'}]};
 v.lc.rows=[r];v.lc.cwState.set('10',{result:{requests:[r],source_status:[],summary:{classification:'request_diagnosis',diagnosis:r.diagnosis}}});
 for(const html of [v.detailHTML(r,'10'),v.cloudWatchBlockBody('10')]){
  for(const term of ['nginx：本次完整查询的证据未记录','newapi：补查超时','connect_ms','Monitor 保留来源缺项 &lt;script&gt;'])assert.ok(html.includes(term),term);
  assert.ok(!html.includes('<script>'));
 }
});

test('copy, list, details and task agree before supplementation, after exact evidence and after an incomplete search',()=>{
 const v=view();
 const missing={field:'failure_stage',status:'not_queried'};
 const a={...row(),diagnostic_ref:'bound-stage',fault:'unknown',fault_reason:'',
   diagnosis:{cause_known:false,reason:'失败阶段待核',responsibility:'待查',missing:[missing]},
   fault_evidence:{fault_class:'unknown',evidence_level:'unavailable',missing:['failure_stage','attempt_id']},
   diagnostic_facts:{errors:[{message:'UNEXPORTED-RAW-EVENT'}]}};
 const b={...a,id:11,diagnostic_ref:'other-stage'};
 v.lc.rows=[a,b];
 function assertViews(r,terms){
   const copied=v.diagnosticCopyText(r);
   for(const output of [v.rowHTML(r),v.detailHTML(r,String(r.id)),copied,v.cloudWatchBlockBody(String(r.id))]){
     for(const term of terms)assert.ok(output.includes(term),term);
   }
   assert.doesNotMatch(copied,/UNEXPORTED-RAW-EVENT/);
   return copied;
 }
 function apply(r,update,status){
   const result={status,source_status:[],summary:{classification:'request_diagnosis'},request_diagnoses:[{ref:r.diagnostic_ref,...update}]};
   v.applyInvestigationDiagnoses(result);
   v.lc.cwState.set(String(r.id),{result});
 }
 apply(a,{},'queued');
 const pending=assertViews(a,['失败阶段待核','原因待补证','证据不足','待查','待精确补查','attempt_id']);
 assert.equal(pending.split('\n').filter(x=>x.includes('待补：failure_stage')).length,1);
 apply(a,{diagnosis:{reason:'同次尝试收到上游连接超时',cause_known:true,evidence_level:'exact',responsibility_code:'upstream',missing:[]},
   fault_evidence:{responsibility:'upstream',fault_class:'transport_timeout',evidence_level:'exact',missing:[],error_code:'timeout'}},'complete');
 const confirmed=assertViews(a,['同次尝试收到上游连接超时','原因已明确','同次尝试精确证据','上游']);
 assert.match(confirmed,/责任方：上游\n/);assert.match(confirmed,/错误码：timeout\n/);
 assert.doesNotMatch(confirmed,/待补：failure_stage|待补：attempt_id|失败阶段待核/);
 const late={status:'partial',source_status:[],requests:[{...a,diagnosis:{cause_known:false,reason:'迟到的待查'}}]};
 v.applyInvestigationDiagnoses(late);v.lc.cwState.set('10',{result:late});
 assert.doesNotMatch(v.cloudWatchBlockBody('10'),/迟到的待查/);
 assert.equal(v.diagnosticCopyText(a),confirmed);
 apply(b,{diagnosis:{reason:'Worker 解析未完成',cause_known:false,evidence_level:'unavailable',responsibility:'待查',
   missing:[{field:'failure_stage',status:'source_parse_incomplete',source_results:{newapi:'source_query_truncated'}}]},
   fault_evidence:{fault_class:'unknown',missing:['failure_stage']}},'partial');
 const partial=assertViews(b,['Worker 解析未完成','原因待补证','证据不足','待查','命中日志尚有解析失败','newapi：补查结果被截断']);
 assert.doesNotMatch(partial,/本次完整查询的证据未记录|原因已明确/);
 assert.equal(v.diagnosticCopyText(a),confirmed);
});
