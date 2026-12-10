// Synthetic local fixtures only. No real customers, sources, SMTP or production API.
export const epoch='fixture-epoch',at=1792138800;
export const access={schema_version:'token-delivery-v1',is_root:true,csrf_token:'fixture-csrf',export_enabled:true,export_configured:true,max_requests:100,max_bytes:4194304,ttl_seconds:3600,export_targets:[{id:'supplier-fixture',source_epoch:epoch,channel_ids:[3],from:at-604800,to:at+604800,allow_customer_pricing:false},{id:'supplier-second',source_epoch:epoch,channel_ids:[4],from:at-604800,to:at+604800,allow_customer_pricing:true}]};
export const health={enabled:false,source_available:false,state:{scan_through:at-60,complete_through:at-300},facts:2,pending_links:1,pending_windows:1,link_states:{unique:1,conflict:1},gap_reasons:['source_range_incomplete']};
export const detectionHealth={enabled:false,policy_configured:true,state:{last_success_at:at,last_reason:'reference_insufficient'},pending_sample_count:1,pending_sample_limit:50,active_references:3,deferred_requests:1};
export const notifyHealth={evaluation_enabled:false,delivery_enabled:false,state:{budget_used:0},counts:[{State:'uncertain',Count:1}],recent:[{created_at:at,severity:'SEV3',evidence_level:'inferred',state:'uncertain',attempts:1,next_at:at+60,reason:'smtp_outcome_unknown'}]};
const missingFields=[{name:'upstream_request_id',reason:'source_missing'},{name:'completion_tokens',reason:'source_null'},{name:'cache_tokens',reason:'source_missing'}];
const pricingSnapshot='{"source":"newapi.logs.other","model_ratio":"0.5","completion_ratio":"2"}';
function requestEvidence(id){return {request_id:'fixture-request-'+id,source_log_id:id,source_created_at:at+id,request_path:'/v1/messages',request_method:'POST',request_length_bytes:'1000',request_length_meaning:'whole_http_request_not_body_or_token_count',request_length_observed_at:at+id+1,recorded_input_tokens:'10000',association_state:'unique',association_reason:'single_match',missing_fields:missingFields,field_sources:{request_id:'newapi.logs.request_id',prompt_tokens:'newapi.logs.prompt_tokens',request_length:'nginx_evidence.request_length'},pricing_snapshot:pricingSnapshot,reference_from:at-3600,reference_through:at,reference_samples:0,reference_reason:'reference_insufficient'};}
export function item(id=10,model='fixture-model'){
 return {display:{...requestEvidence(id),customer_name:'测试客户',channel_name:'测试渠道',input_tokens:'10000',output_tokens:null,cache_read_tokens:null,cache_write_tokens:null,reference_input_tokens:null,input_difference_tokens:null,comparison_kind:'unavailable'},request:{source_epoch:epoch,log_id:id,revision:2,decision_hash:'a'.repeat(64),created_at:at+id,channel_id:3,user_id:2,user_group:'actual-group',model},result:{version:'token-detection-v1',candidate:true,source_complete:false,actual_quota:'9007199254740993',formula_difference_quota:'1',estimated_loss_quota:null,rules:[{name:'historical_price_difference',eligible:true,hit:true,evidence_level:'exact',reason:'logged_formula_difference_not_supplier_wallet'},{name:'input_inflation',eligible:false,hit:false,evidence_level:'unavailable',reason:'reference_insufficient'}],price:{supported:true,subject:'customer_wallet',unit:'USD',quota_per_unit:'500000',quota:'9007199254740992',raw_quota:'9007199254740992',method:'historical_formula_v1'},reference:{status:'insufficient',reason:'reference_insufficient',from:at-3600,through:at,upper:null,sample_count:0,samples:[],gaps:['reference_insufficient']},estimate_reason:'reference_loss_not_supported',gaps:['source_window_incomplete']}};
}
export function report(q={},model='fixture-model'){
 const items=[item(q.after_id?(q.newest_first?9:11):10,model)];
 return {range:{from:at-86400,to:at+3600,...q,source_epoch:q.source_epoch||epoch},summary:{unique_candidate_dimensions:{customers:1,channels:1,groups:1,models:1},source_complete:false,unprocessed_requests:1,insufficient_requests:1,observed_results:2,candidate_requests:2,amounts:{formula:{subject:'customer_wallet',unit:'USD',quota_per_unit:'500000',method:'historical_formula_v1',count:2,quota:'2',amount_fraction:'1/250000'}},unavailable_by_method_and_reason:{'input_upper_reference_v1:reference_insufficient':2},gaps:['detection_disabled','source_range_incomplete']},analysis:{status_counts:{candidate:2,insufficient:0,not_hit:0},calculable_candidates:{historical_formula_v1:2,input_upper_reference_v1:0},breakdown:[{kind:'channel_id',key:'3',requests:2,candidate_requests:2},{kind:'user_id',key:'2',requests:2,candidate_requests:2},{kind:'model',key:model,requests:2,candidate_requests:2},{kind:'group',key:'actual-group',requests:2,candidate_requests:2},{kind:'hour',key:String(Math.floor(at/3600)*3600),requests:2,candidate_requests:2}]},items,has_more:!q.after_id,source_complete_through:at-300,generated_at:at};
}
export function detail(revision=2){
 const i=item();return {revision,recorded_at:at+60,decision_hash:i.request.decision_hash,evidence:{version:'token-detection-v1',input:{fact:{...i.request,...requestEvidence(i.request.log_id),missing_fields:JSON.stringify(missingFields),pricing_snapshot:pricingSnapshot,request_length_version:'request-length-v1',request_length:1000,length_state:'valid',link_state:'unique',link_reason:'single_match',evidence_level:'exact'},usage:{version:'token-facts-v1',source:'newapi.logs.type2',adapter:'newapi-rc26',semantic:'anthropic_native',semantic_reason:'native_excludes_cache',total_input:10000,fields:{prompt_tokens:{state:'valid',value:'10000'},completion_tokens:{state:'null'},cache_tokens:{state:'missing'}}},hmac_refs:[],entry:{}},policy:{version:'synthetic-policy-v1'},result:i.result}};
}
export const receipt={id:'b'.repeat(64),count:1,bytes:80,sha256:'c'.repeat(64),expires_at:at+3600};

// The same four consumptions progress from zero to three to four first decisions.
export function progressFixture(q,stage){
 const outcomes={
  initial:['pending','pending','pending','pending'],
  mixed:['candidate','insufficient','not_hit','pending'],
  done:['candidate','insufficient','not_hit','not_hit']
 }[stage];
 const counts={pending:0,insufficient:0,not_hit:0,candidate:0};
 const rows=outcomes.map((status,i)=>{
  const row=item(101+i);
  counts[status]++;
  row.request.revision=status==='pending'?0:2;
  row.result={...row.result,status,candidate:status==='candidate',update_pending:stage==='mixed'&&i===0,
   source_complete:true,rules:status==='pending'?[]:[{name:'historical_price_difference',eligible:status!=='insufficient',hit:status==='candidate'}]};
  return row;
 });
 const r=report(q);
 r.items=rows.filter(row=>!q.status||row.result.status===q.status);
 if(q.newest_first)r.items.reverse();
 r.has_more=false;r.source_complete_through=at;
 r.latest_progress={collected_through:at,live_cursor_at:at-30,repair_cursor_at:at-1700,detected_through:at-60,decision_committed_at:at,sample_count:4,states:counts};
 r.summary={...r.summary,observed_results:4,source_complete:true,amounts:{},unprocessed_requests:counts.pending,insufficient_requests:counts.insufficient,
  candidate_requests:r.items.filter(row=>row.result.candidate).length,update_pending_requests:stage==='mixed'?1:0,gaps:[]};
 r.analysis={...r.analysis,status_counts:counts,breakdown:[],rule_coverage:{historical_price_difference:[4-counts.pending-counts.insufficient,counts.candidate],input_inflation:[0,0]}};
 return r;
}

const progressSourceHealth={
 ...health,enabled:true,available:true,source_available:false,source_configured:true,facts:4,gap_reasons:[],
 tasks:[
  {task:'live',status:'failed',through:at-60,window_from:at-60,window_to:at,cursor_at:at-30,last_success_at:at-90,last_failure_at:at,last_failure_reason:'source_receive_timeout',timing:{observed_at:at,wait_us:3000,source_sql_us:997000,connection_us:1000,execute_us:26000,receive_us:970000,write_us:0}},
  {task:'ingest',status:'success',through:at-600,last_success_at:at,last_failure_at:at-600,last_failure_reason:'source_wait_timeout',timing:{observed_at:at,wait_us:2000,source_sql_us:7000,write_us:5000}},
  {task:'repair',status:'success',through:at-1800,cursor_at:at-1700,window_from:at-1800,window_to:at-1500,last_success_at:at,last_failure_at:0,timing:{observed_at:at,wait_us:1000,source_sql_us:6000,write_us:4000}}
 ],entry_source:{mode:'off',nginx_enabled:true,reason:'source_off'}
};

export function progressHealth(stage){
 if(stage!=='done')return progressSourceHealth;
 return {...progressSourceHealth,entry_source:{mode:'pilot',nginx_enabled:true,reason:'entry_store_unavailable'},
  tasks:progressSourceHealth.tasks.map(t=>{
   if(t.task==='live')return {...t,status:'success',last_success_at:at+60};
   if(t.task==='ingest')return {...t,status:'failed',last_failure_at:at+60,last_failure_reason:'source_wait_timeout'};
   return t;
  })
 };
}
