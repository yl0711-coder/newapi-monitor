/* Local Token findings: candidates do not confirm supplier overcharging. */
(function(){
'use strict';
const $=id=>document.getElementById(id);
const state={active:false,inited:false,seq:0,detailSeq:0,exportSeq:0,abort:null,detailAbort:null,exportAbort:null,refreshTimer:null,refreshHandlersInited:false,query:null,report:null,items:[],loadedQuery:'',loadedPages:0,selected:new Map(),access:null,receipt:null,exportRequest:null,breakdownLimit:40,
 health:{facts:null,detection:null,notify:null,failed:[]}};
const rules={input_inflation:'输入计量放大',cache_structure:'缓存计费结构变化',usage_format:'用量格式异常',historical_price_difference:'日志计价差异',telemetry_gap:'采集缺口'};
const levels={exact:'直接日志事实',correlated:'相关性证据',inferred:'统计推断',unavailable:'证据不可用'};
const methods={observed_consumption_not_loss:'涉及消费（不是损失）',historical_formula_v1:'可复算日志费用差额',input_upper_reference_v1:'参考估计损失',contemporary_scaled_cache_v1:'同期对照估计（缓存同比例缩放）',historical_scaled_cache_v1:'历史参考估计（缓存同比例缩放）'};
const statuses={candidate:'异常候选，待核查',insufficient:'证据不足（有规则待补证）',not_hit:'可用规则未命中（不等于确认正常）',pending:'待首判'};
const shortStatuses={candidate:'异常候选',insufficient:'证据不足',not_hit:'未命中',pending:'待首判'};
const detectionStates={source_pending:'来源待处理',source_failed:'来源读取失败，等待重试',association_pending:'关联待处理',association_ambiguous:'关联多义，等待复核',association_conflict:'关联冲突，等待证据',detection_pending:'检测排队中',evidence_insufficient:'证据不足，未确认',statistical_candidate:'统计候选，待核查',log_formula_difference:'日志公式差额',local_metering_difference:'本地计量差异已核实',local_formula_consistent:'本地公式一致（不代表上游正常）',not_hit:'可用规则未命中（不等于确认正常）'};
const fieldStates={derived:'按已核验版本推导',valid:'有效',missing:'缺失',null:'null',sentinel:'哨兵',invalid:'非法',unsupported:'不支持'};
const gapLabels={detection_disabled:'检测未启用；仅查询已保存历史',detection_pending_or_stale:'存在待检测或已过时的判断',source_range_incomplete:'所选窗口来源覆盖不完整',summary_truncated_not_full_population:'汇总超过 5000 条预算，完整总量未就绪；请缩小范围',reference_loss_not_supported:'参考不足或不支持此估计',historical_pricing_adapter_unverified:'历史计价适配未经确认',source_window_incomplete:'来源窗口尚未完整',comparable_fields_missing:'缺少可比字段',reference_insufficient:'参考不足',threshold_unconfigured:'规则阈值未配置',smtp_disabled_or_unavailable:'SMTP 未启用或不可用',notification_delivery_disabled:'实际通知已关闭',notification_ttl_expired:'通知已过有效期',smtp_outcome_unknown:'SMTP 结果不确定，将有界重试',notification_attempts_exhausted:'重试次数已耗尽',local_notification_incomplete:'本轮通知处理未完整',notification_capacity_or_budget_limited:'通知容量或日预算受限'};
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const validLogID=v=>typeof v==='string'?/^[1-9]\d{0,18}$/.test(v)&&BigInt(v)<=9223372036854775807n:Number.isSafeInteger(v)&&v>0;
Object.assign(gapLabels,{model_mapping_unverified:'历史模型映射未记录；仅作统计候选判断',reference_samples_or_channels_insufficient:'同模型、相近大小的跨渠道参考不足',reference_query_truncated:'参考查询达到上限，尚不能完成比较',reference_snapshot_capacity:'参考样本超过证据保存上限，尚不能完成比较',unverified_statistical_reference:'统计参考；不代表已确认真实 Token 数',input_exceeds_frozen_statistical_bound:'完整输入超过冻结的同模型统计参考上界',statistical_comparison_not_token_truth:'完整输入未超过统计阈值；不证明真实 Token 数',supplier_independence_unverified:'不同渠道的供应商独立性未确认',same_size_does_not_prove_same_content:'入口大小相同不证明正文相同',encoding_and_conversion_unknown:'历史编码与协议转换信息不足',evidence_insufficient:'部分请求的判断证据不足'});
Object.assign(gapLabels,{anchor_frozen_reference_capacity:'新增参考达到上限，继续使用已校验的冻结参考',reference_expansion_capacity:'本次参考扩展受限；判断使用原冻结窗口及样本'});
Object.assign(gapLabels,{logged_format_consistent_not_usage_truth:'日志字段格式一致；不代表已核实真实用量',usage_fields_or_semantic_incomplete:'用量字段或计量语义不足',cache_reference_or_price_incomplete:'缓存参考或历史价格不足',cache_reference_insufficient:'缓存对照样本不足',local_formula_consistent_not_upstream_verification:'本站历史公式复算一致；不代表已核实上游用量'});
gapLabels.recorded_total_differs_from_usage_components='来源记录的总输入与按已记录计量语义合计的输入字段不一致';
Object.assign(gapLabels,{logged_formula_difference_not_supplier_wallet:'站内扣费与历史计价公式的复算结果有差额',historical_input_above_upper_reference:'完整输入超过历史样本的参考上界',contemporary_input_above_upper_reference:'完整输入超过同期样本的参考上界',cache_mix_shift_ttl_route_or_content_unverified:'缓存与普通输入的计费构成偏离对照，缓存时效、路由和内容仍待核实'});
Object.assign(gapLabels,{price_delta:'站内扣费与历史计价公式的复算结果有差额',historical_formula_difference:'站内扣费与历史计价公式的复算结果有差额',historical_formula_matches:'站内扣费与历史计价公式的复算结果一致',normal_fact_retention_limit:'部分普通观察已超出保留期'});
Object.assign(gapLabels,{reference_samples_insufficient:'满足可比条件的样本数量不足',reference_channels_insufficient:'满足可比条件的其他渠道数量不足',no_comparable_samples_in_window:'窗口内没有满足全部可比条件的样本',source_field_not_adapted:'源字段存在，但当前适配尚不支持',comparable_samples_unavailable:'字段可比，但合格参考不足',versioned_emitter_semantic:'由已核验生产版本的日志写入语义确定'});
const reason=v=>{const text=String(v||'');if(gapLabels[text])return gapLabels[text];if(text.startsWith('incompatible:'))return '不可比字段：'+text.slice(13);const at=text.indexOf(':');return at>0&&rules[text.slice(0,at)]?rules[text.slice(0,at)]+'：'+reason(text.slice(at+1)):text||'无已记录错误'};
const time=v=>Number(v)>0?new Date(Number(v)*1000).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false}):'尚无记录';
function contractOperandsBody(u){
 if(!u.source_contract)return '';
 return '<h4>已核验来源版本与派生操作数</h4><p>原始字段保持其缺失状态；以下仅按指定来源、版本和时间范围解释日志省略字段。</p><pre>'+esc(JSON.stringify(u.source_contract,null,2))+'</pre><dl>'+Object.entries(u.contract_operands||{}).map(([k,v])=>'<dt>'+esc(k)+'</dt><dd>'+esc(v.value)+'；依据 '+esc(v.reason)+'</dd>').join('')+'</dl>';
}
function whole(v){if(v==null||v==='')return '不可计算';if(typeof v==='number'&&!Number.isSafeInteger(v))return '超出页面整数精度，请核对原始计数字符串';try{return BigInt(v).toLocaleString('zh-CN')}catch{return '不可计算'}}
function fraction(v){
 if(v==null)return '不可计算';
 try{const parts=String(v).split('/');if(parts.length>2)return '不可计算';let n=BigInt(parts[0]),d=BigInt(parts[1]||'1');if(d<=0n)return '不可计算';const sign=n<0n?'-':'';if(n<0n)n=-n;const scaled=n*1000000n/d,tail=String(scaled%1000000n).padStart(6,'0').replace(/0+$/,'');return (n*1000000n%d?'≈':'')+sign+(scaled/1000000n).toLocaleString('zh-CN')+(tail?'.'+tail:'')}catch{return '不可计算'}
}
let timeCalendar=null,timeTarget='',draftPreset='today';
const exactBounds={};
function readTimeBound(id){return $(id+'Date').value+'T'+$(id+'Time').value}
function writeTimeBound(id,value,exact){$(id+'Date').value=value.slice(0,10);$(id+'Time').value=value.slice(11,16);exactBounds[id]=exact}
function setTimePreset(preset){
 draftPreset=preset;
 for(const button of document.querySelectorAll('#taPresets button')){
  const selected=button.hasAttribute('data-ta-today')?preset==='today':
   button.hasAttribute('data-ta-fixed')?preset==='fixed':preset===button.dataset.taWindow;
  button.setAttribute('aria-pressed',String(selected));
 }
}
function beijingToday(){
 const now=Math.floor(Date.now()/1000);
 const from=Math.floor((now+28800)/86400)*86400-28800;
 return {from,to:now};
}
function selectTimePreset(preset){
 setTimePreset(preset);
 if(preset==='fixed')return;
 const end=Math.floor(Date.now()/60000)*60;
 const {from,to}=preset==='today'?beijingToday():{from:end-Number(preset)*86400,to:end};
 writeTimeBound('taFrom',inputTime(from));
 writeTimeBound('taTo',inputTime(to));
}
function closeTimePicker(){if($('taTimeDialog')?.open)$('taTimeDialog').close();timeTarget=''}
function openTimePicker(id){
 if(!['taFrom','taTo'].includes(id))return;
 const dialog=$('taTimeDialog');
 if(!window.flatpickr||!window.monitorMinuteCalendar||!dialog?.showModal){$(id+'Date').focus();showError('日历暂不可用，请使用日期和时间输入框。');return}
 timeTarget=id;
 if(!timeCalendar)timeCalendar=window.monitorMinuteCalendar($('taCalendarInput'),$('taCalendar'),$('taHour'),$('taMinute'));
 const draft=readTimeBound(id);
 const value=Number.isFinite(parseTime(draft))?draft:inputTime(Math.floor(Date.now()/60000)*60);
 timeCalendar.setDate(value.slice(0,10),false,'Y-m-d');
 $('taHour').value=value.slice(11,13);$('taMinute').value=value.slice(14,16);
 $('taTimeTitle').textContent=(id==='taFrom'?'开始':'结束')+'日期和时间（北京时间）';
 dialog.showModal();timeCalendar.calendarContainer.querySelector('.selected')?.focus();
}
function applyTimePicker(){
 const date=timeCalendar?.selectedDates[0];
 if(!date||!timeTarget)return;
 const value=timeCalendar.formatDate(date,'Y-m-d')+'T'+$('taHour').value+':'+$('taMinute').value;
 if(!Number.isFinite(parseTime(value)))return;
 writeTimeBound(timeTarget,value);setTimePreset('fixed');closeTimePicker();
}
function inputTime(v){return new Date((v+28800)*1000).toISOString().slice(0,16)}
function parseTime(v){if(!/^\d{4}-\d\d-\d\dT\d\d:\d\d$/.test(v))return NaN;const ts=Date.parse(v+':00+08:00')/1000;return Number.isFinite(ts)&&inputTime(ts)===v?ts:NaN}
const assessmentPolicyLabels={rule_policy_recheck_pending:'规则版本或生效参数已变化，保留事实正在复核',frozen_prior_policy_without_retained_observation:'部分历史判断沿用旧规则，原观察已过保留期',frozen_policy_unverified_without_retained_observation:'历史判断的生效参数未记录，原观察已过保留期'};
Object.assign(gapLabels,assessmentPolicyLabels);
gapLabels.reference_changes_pending='所选时间范围的参考样本正在修订，相关请求需重新判断';
gapLabels.loss_method_unrecorded_or_unsupported='冻结记录未提供可合计的估算方法';
gapLabels.detection_queue_rebuilding='检测队列正在分批恢复；当前待处理计数尚不完整';
gapLabels.detection_health_counts_rebuilding='检测状态计数正在重建，当前总量未知；最新窗口按实际处理进度展示';
const assessmentLabels={statistical_candidate:'统计候选，待核查',evidence_insufficient:'证据不足',log_formula_difference:'日志公式差额',local_metering_difference:'本地计量差异已核实',local_formula_consistent:'本地日志公式一致',logged_usage_inconsistency:'日志用量字段不一致'};
Object.assign(gapLabels,{health_counts_rebuilding:'健康计数正在重建，当前计数不可用',health_counts_inconsistent:'健康计数不一致，等待后台重建',local_health_unavailable:'本地健康状态暂不可用',no_detection_checkpoint:'尚无检测提交记录',local_detection_health_unavailable:'检测状态暂不可用',local_detection_capacity_unavailable:'检测容量计数暂不可用',local_detection_backlog_unavailable:'检测队列状态暂不可用',upstream_billing_evidence_missing:'上游真实 Token 与扣账证据未取得'});
assessmentLabels.partially_evaluated='部分规则已判断，其余等待证据';
detectionStates.partially_evaluated='部分规则已判断，其余等待证据';
function resultStatus(r){
 if(Object.hasOwn(statuses,r.status))return r.status;
 if(r.candidate)return 'candidate';
 return !r.source_complete||(r.rules||[]).some(x=>!x.eligible)?'insufficient':'not_hit';
}
function init(){
 if(state.inited)return;state.inited=true;
 selectTimePreset('today');$('taStatusFilter').value='';
 for(const id of ['taFrom','taTo'])for(const part of ['Date','Time'])$(id+part).addEventListener('input',()=>{delete exactBounds[id];setTimePreset('fixed')});
 $('taFilters').addEventListener('submit',e=>{e.preventDefault();applyFilters()});
 $('taRefresh').addEventListener('click',()=>load(false,true));
 $('taReset').addEventListener('click',()=>{for(const id of ['taChannel','taGroup','taModel','taRule','taEvidence','taMethod','taStatusFilter'])$(id).value='';selectTimePreset('today');state.query=null;state.loadedQuery='';applyFilters()});
 $('taStatusFilter').addEventListener('change',()=>selectStatus($('taStatusFilter').value));
 $('taCandidateOnly').addEventListener('click',()=>selectStatus('candidate'));
 document.querySelectorAll('#taPresets button').forEach(button=>button.addEventListener('click',()=>{
  selectTimePreset(button.hasAttribute('data-ta-today')?'today':button.dataset.taWindow||'fixed');
  applyFilters();
 }));
 document.querySelectorAll('[data-ta-picker]').forEach(b=>b.addEventListener('click',()=>openTimePicker(b.dataset.taPicker)));
 $('taTimeCancel').addEventListener('click',closeTimePicker);$('taTimeApply').addEventListener('click',applyTimePicker);
 $('taTimeDialog').addEventListener('keydown',e=>{if(e.key==='Escape'){e.preventDefault();e.stopPropagation();closeTimePicker()}},true);
 $('taTimeDialog').addEventListener('close',()=>{if(!$('taTimeDialog').open)timeTarget=''});
 $('taNext').addEventListener('click',()=>load(true));
 $('taList').addEventListener('click',e=>{
  if(e.target.closest?.('.ta-select-column'))return;
  const button=e.target.closest?.('tr')?.querySelector('[data-ta-detail]');
  if(button)openDetail(state.items[Number(button.dataset.taDetail)]);
 });
 $('taList').addEventListener('change',e=>{const el=e.target;if(!el.matches('[data-ta-select]'))return;const item=state.items[Number(el.dataset.taSelect)];if(!item)return;const h=item.request;if(!validLogID(h.log_id)||!h.revision)return;if(el.checked)state.selected.set(h.log_id,{log_id:h.log_id,revision:h.revision,decision_hash:h.decision_hash});else state.selected.delete(h.log_id);invalidateExport();syncExport()});
 $('taSummary').addEventListener('click',e=>{
  const b=e.target.closest?.('[data-ta-status]');if(!b||!state.query)return;
  selectStatus(b.dataset.taStatus);
 });
 $('taAmounts').addEventListener('click',e=>{const b=e.target.closest?.('[data-ta-amount]');if(!b)return;const a=state.report?.summary.amounts[b.dataset.taAmount];if(a){state.query={...state.query,status:'candidate',method:a.method,estimate_method:a.method==='input_upper_reference_v1'?a.method:'',subject:a.subject,unit:a.unit,quota_per_unit:a.quota_per_unit,unavailable:false};syncInputs();load()}});
 $('taUnavailable').addEventListener('click',e=>{const b=e.target.closest?.('[data-ta-unavailable]');if(b){state.query={...state.query,status:'candidate',method:b.dataset.taUnavailable,estimate_method:'',unavailable:true,subject:'',unit:'',quota_per_unit:''};syncInputs();load()}});
 $('taDimension').addEventListener('change',()=>{state.breakdownLimit=40;renderBreakdown()});
 $('taBreakdownMore').addEventListener('click',()=>{state.breakdownLimit+=40;renderBreakdown()});
 $('taBreakdown').addEventListener('click',e=>{const b=e.target.closest?.('[data-ta-dimension]');if(!b)return;const v=state.report?.analysis.breakdown[Number(b.dataset.taDimension)];if(!v)return;const q={...state.query};if(v.kind==='hour'){q.timePreset='fixed';q.from=Math.max(q.from,Number(v.key));q.to=Math.min(q.to,Number(v.key)+3600)}else {q[v.kind]=['channel_id','user_id'].includes(v.kind)?Number(v.key):v.key;q[({channel_id:'channel_set',user_id:'user_set',group:'group_set',model:'model_set'})[v.kind]]=true}state.query=q;syncInputs();load()});
 $('taDetailClose').addEventListener('click',closeDetail);
 $('taUsageLog').addEventListener('click',()=>{
  const h=state.detailItem?.request;
  if(!state.access?.is_root||!h?.source_epoch||!validLogID(h.log_id)||$('taDetail').open===false)return;
  closeDetail();
  window.monitorNavigate('usage-logs',{source_epoch:h.source_epoch,log_id:String(h.log_id)});
 });
 $('taDetail').addEventListener('cancel',()=>{state.detailSeq++;state.detailAbort?.abort()});
 $('taRevisionForm').addEventListener('submit',e=>{e.preventDefault();if(state.detailItem)openDetail(state.detailItem,Number($('taRevision').value))});
 $('taOriginal').addEventListener('click',()=>{if(state.detailItem)openDetail(state.detailItem,1)});
 $('taLatest').addEventListener('click',()=>{if(state.detailItem)openDetail(state.detailItem,state.detailItem.request.revision)});
 $('taTarget').addEventListener('change',()=>{invalidateExport();$('taExportConfirm').checked=false;syncExport()});
 $('taCustomerPrices').addEventListener('change',()=>{invalidateExport();syncExport()});
 $('taExportConfirm').addEventListener('change',()=>{if(!$('taExportConfirm').checked)invalidateExport();syncExport()});
 $('taCreateExport').addEventListener('click',createExport);$('taDownloadExport').addEventListener('click',downloadExport);
 $('taExactSearch')?.addEventListener('submit',async e=>{
  e.preventDefault();const q=state.query,seq=state.seq,kind=$('taSearchKind').value,id=$('taSearchID').value.trim(),list=$('taSearchResults');
  list.replaceChildren();if(!id||!state.access?.is_root)return;
  $('taSearchNote').textContent='正在读取本地记录…';
  try{
   const data=await api('search',{from:q.from,to:q.to,source_epoch:state.access.source_epoch,[kind]:id},new AbortController(),state.access.csrf_token);
   if(seq!==state.seq||!state.active)return;
   $('taSearchID').value='';$('taSearchNote').textContent='匹配 '+data.items.length+' 条'+(data.has_more?'，请缩小时间范围':'');
   for(const hit of data.items){const b=document.createElement('button');b.type='button';b.textContent=time(hit.created_at)+' · '+hit.log_id;b.onclick=()=>openDetail({request:hit,result:{local_source:true}});list.appendChild(b)}
  }catch(err){if(seq===state.seq&&state.active)$('taSearchNote').textContent=err.message}
 });
 ensureRefreshHandlers();
}
window.tokenAnomalyActivate=function(){
 init();state.active=true;const nav=window.monitorNavigationContext?.()||{};
 if(state.invalidWindow){state.invalidWindow=false;state.query=null;selectTimePreset('today');$('taStatusFilter').value=''}
 if(nav.channel_id||nav.model||nav.group||nav.token_rule||nav.token_from||nav.token_to||nav.token_event||nav.token_epoch){
  state.query={...beijingToday(),timePreset:'today',status:'candidate',channel_id:Number(nav.channel_id)||0,model:nav.model||'',group:nav.group||'',source_epoch:nav.token_epoch||''};
  const from=Number(nav.token_from),end=Number(nav.token_to);
  if(nav.token_event)state.query.event_key=nav.token_event;
  if(nav.token_from||nav.token_to){
   state.query.timePreset='fixed';
   state.query.from=from;state.query.to=end;
   state.query.group_set=nav.group!==undefined;state.query.model_set=nav.model!==undefined;
   const validDate=ts=>Number.isSafeInteger(ts)&&ts>0&&Number.isFinite(new Date((ts+28800)*1000).getTime());
   if(!validDate(from)||!validDate(end)||end<=from||end-from>7*86400){
    window.tokenAnomalyDeactivate();state.active=true;state.invalidWindow=true;
    state.report=null;state.items=[];state.loadedQuery='';state.loadedPages=0;state.selected.clear();invalidateExport();syncExport();
    for(const id of ['taList','taSummary','taAmounts','taUnavailable','taBreakdown','taUpdated','taScope','taMatches','taWindowGaps'])$(id).textContent='';
    $('taCandidateCount').textContent='异常候选数待核';
    $('taNext').disabled=true;$('taList').setAttribute('aria-busy','false');$('taCoverage').hidden=true;$('taVisibleStatus').textContent='尚未查询';
    for(const [id,key] of [['taFrom','from'],['taTo','to']])if(!validDate(state.query[key])){delete state.query[key];writeTimeBound(id,'')}
    syncInputs();showError('通知冻结窗口无效，请明确选择最多 7 天的范围；未自动替换日期。');return;
   }
  }
  if(rules[nav.token_rule]&&nav.token_rule!=='telemetry_gap')state.query.rule=nav.token_rule;syncInputs()
 }

 if(!state.query){try{state.query=readFilters()}catch(e){showError(e.message);return}}load();scheduleRefresh();
};
window.tokenAnomalyDeactivate=function(){closeTimePicker();state.active=false;state.seq++;state.abort?.abort();state.abort=null;state.healthAbort?.abort();state.healthAbort=null;state.exportSeq++;state.exportAbort?.abort();state.exportAbort=null;closeDetail();if(state.refreshTimer){clearTimeout(state.refreshTimer);state.refreshTimer=null}syncExport()};
function scheduleRefresh(){
 if(state.refreshTimer)clearTimeout(state.refreshTimer);
 state.refreshTimer=null;
 const pane=$('tab-anomalies');
 if(!state.active||state.invalidWindow||document.hidden||pane?.hidden)return;
 state.refreshTimer=setTimeout(()=>{
  state.refreshTimer=null;
  if(state.active&&!document.hidden&&!pane?.hidden&&!state.abort)load(false,true);
  scheduleRefresh();
 },30000);
 state.refreshTimer?.unref?.();
}
function ensureRefreshHandlers(){
 if(state.refreshHandlersInited)return;
 state.refreshHandlersInited=true;
 const refreshIfVisible=()=>{
  const pane=$('tab-anomalies');
  if(!state.active||document.hidden||pane?.hidden)return;
  if(!state.abort)load(false,true);scheduleRefresh();
 };
 window.addEventListener?.('focus',refreshIfVisible);
 document.addEventListener?.('visibilitychange',()=>{
  if(document.hidden){if(state.refreshTimer){clearTimeout(state.refreshTimer);state.refreshTimer=null}}
  else refreshIfVisible();
 });
}
function readFilters(){
 const bound=(id,previous)=>{
  const value=readTimeBound(id);
  return previous&&inputTime(previous)===value?previous:parseTime(value);
 };
 const {from,to}=draftPreset==='today'?beijingToday():{from:bound('taFrom',exactBounds.taFrom),to:bound('taTo',exactBounds.taTo)};
 const channel=$('taChannel').value.trim();
 const methodChoice=$('taMethod').value,legacy=methodChoice==='legacy_recorded_reference',method=legacy?'input_upper_reference_v1':methodChoice;
 if(!Number.isFinite(from)||!Number.isFinite(to)||to<from||(to===from&&draftPreset!=='today')||to-from>7*86400)throw Error('请选择有效的北京时间起止，结束晚于开始，范围最多 7 天。');
 if(channel&&(!/^[1-9]\d*$/.test(channel)||!Number.isSafeInteger(Number(channel))))throw Error('渠道 ID 必须是正整数');
 return {timePreset:draftPreset,...(state.query?.event_key?{event_key:state.query.event_key}:{}),user_id:state.query?.user_id||0,user_set:!!state.query?.user_set,channel_set:!channel&&state.query?.channel_id===0&&!!state.query?.channel_set,group_set:$('taGroup').value.trim()===(state.query?.group||'')&&!!state.query?.group_set,model_set:$('taModel').value.trim()===(state.query?.model||'')&&!!state.query?.model_set,...(state.query?.method===method?{subject:state.query?.subject||'',unit:state.query?.unit||'',quota_per_unit:state.query?.quota_per_unit||'',unavailable:!!state.query?.unavailable}:{}),source_epoch:state.query?.source_epoch||state.access?.source_epoch||'',from,to,channel_id:channel?Number(channel):0,model:$('taModel').value.trim(),group:$('taGroup').value.trim(),status:$('taStatusFilter').value,rule:$('taRule').value,evidence_level:$('taEvidence').value,method,estimate_method:legacy?'input_upper_reference_v1':'',limit:50};
}
function selectStatus(status){
 if(!state.query)return;
 $('taStatusFilter').value=status;state.query={...state.query,status};load();
}
function syncInputs(){const q=state.query||{};setTimePreset(q.timePreset||'fixed');if(q.from)writeTimeBound('taFrom',inputTime(q.from),q.from);if(q.to)writeTimeBound('taTo',inputTime(q.to),q.to);for(const [id,key]of [['taChannel','channel_id'],['taGroup','group'],['taModel','model'],['taStatusFilter','status'],['taRule','rule'],['taEvidence','evidence_level'],['taMethod','method']])$(id).value=id==='taMethod'&&q.estimate_method==='input_upper_reference_v1'?'legacy_recorded_reference':q[key]||''}
function applyFilters(){
 try{
  const resume=state.invalidWindow;
  state.query=readFilters();state.invalidWindow=false;load();
  if(resume)scheduleRefresh();
 }catch(e){showError(e.message)}
}
function showError(message){$('taError').hidden=false;$('taError').textContent=message}
async function api(path,body,controller,csrf){
 const headers={Accept:'application/json'};if(body!==undefined)headers['Content-Type']='application/json';if(csrf)headers['X-Monitor-Token-CSRF']=csrf;
 const r=await fetch('/anomalies/token/'+path,{method:body===undefined?'GET':'POST',headers,body:body===undefined?undefined:JSON.stringify(body),cache:'no-store',credentials:'same-origin',signal:controller?.signal});
 const data=await r.json();if(!r.ok){const e=Error(data.error||'本地查询失败');e.status=r.status;throw e}return data;
}
function tokenQueryIdentity(q){return JSON.stringify([q.timePreset==='today',q.from,q.timePreset==='today'?0:q.to,q.user_id||0,q.channel_id||0,['user_set','channel_set','group_set','model_set','unavailable'].map(k=>!!q[k]),['source_epoch','event_key','group','model','status','rule','evidence_level','method','estimate_method','subject','unit','quota_per_unit'].map(k=>String(q[k]||''))])}
async function load(next=false,live=false){
 if(!state.active||state.invalidWindow)return;
 const applied={...state.query};
 if(!next&&applied.timePreset==='today')Object.assign(applied,beijingToday());
 $('taCandidateOnly').setAttribute('aria-pressed',String(applied.status==='candidate'));
 state.healthAbort?.abort();state.abort?.abort();const controller=new AbortController(),seq=++state.seq;state.abort=controller;if(!live)closeDetail();
 if(!live&&!next){state.selected.clear();invalidateExport()}syncExport();
 const {timePreset,...filter}=applied;
 const q={...filter,newest_first:true,limit:50};
 const dayChanged=live&&timePreset==='today'&&applied.from!==state.query.from;
 const checkedExport=live&&state.access?.is_root&&state.exportRequest&&exportRangeMatches(state.exportRequest,applied)?state.exportRequest:null;
 if(checkedExport){
  const {from,to,selection}=checkedExport.body;
  q.check_selection=selection;q.selection_range={from,to};
 }
 const preserving=!!state.report&&state.loadedQuery===tokenQueryIdentity(applied),refreshPages=!next&&preserving?Math.max(1,state.loadedPages):1;
 if(next&&state.items.length){const h=state.items.at(-1).request;q.after_at=h.created_at;q.after_id=h.log_id;q.snapshot=state.report?.snapshot}else if(!preserving){state.items=[];$('taList').innerHTML='';state.report=null;state.loadedPages=0;$('taSummary').textContent='正在读取本地结果…';$('taAmounts').innerHTML='';$('taUnavailable').innerHTML='';$('taBreakdown').innerHTML=''}
 if(!preserving){
  $('taMatches').textContent='';$('taCandidateCount').textContent='异常候选数待核';
  $('taCoverage').textContent='';$('taWindowGaps').textContent='';
  $('taVisibleStatus').textContent='查询中…';
 }
 $('taError').hidden=true;$('taList').setAttribute('aria-busy','true');$('taNext').disabled=true;$('taUpdated').textContent='读取中…';
 if(timePreset==='today'&&q.from===q.to){
  // The SQL interval is half-open and empty at 00:00:00. Let the clock
  // advance one source second before issuing the first query of the day.
  $('taVisibleStatus').textContent='北京日期已更新，等待首秒结束';
  writeTimeBound('taFrom',inputTime(q.from));writeTimeBound('taTo',inputTime(q.to));
  state.abort=null;
  setTimeout(()=>{if(state.active&&seq===state.seq)load(false,true)},1000-Date.now()%1000);
  return;
 }
 const report=api('detection/query',q,controller);
 startHealthReads(seq);
 try{
  let r=await report;
  if(seq!==state.seq||!state.active)return;
  if(r.available===false)throw Error('本地检测结果暂不可用，保留上次结果；当前覆盖未知');
  if(!r.summary||!Array.isArray(r.items)||!r.range||!r.analysis)throw Error('本地报告结构不完整');
  let pages=1,refreshed=r.items;
  // Refresh the pages already opened. Publish them together so a slow or
  // failed later page keeps the previous visible snapshot and page position.
  while(!next&&preserving&&pages<refreshPages&&r.has_more&&r.items.length){
   const last=r.items.at(-1).request;
   r=await api('detection/query',{...q,source_epoch:r.range.source_epoch,after_at:last.created_at,after_id:last.log_id,snapshot:r.snapshot},controller);
   if(seq!==state.seq||!state.active)return;
   if(r.available===false)throw Error('本地检测结果暂不可用，保留上次结果；当前覆盖未知');
   if(!r.summary||!Array.isArray(r.items)||!r.range||!r.analysis)throw Error('本地报告结构不完整');
   refreshed=refreshed.concat(r.items);pages++;
  }
  if(!next)r={...r,items:[...new Map(refreshed.map(x=>[x.request.source_epoch+':'+x.request.log_id,x])).values()]};
  const liveView=live?captureLiveView():null;state.reportReadFailed=false;
  state.report=r;state.query={...applied,source_epoch:r.range.source_epoch};state.items=next?[...new Map(state.items.concat(r.items).map(x=>[x.request.source_epoch+':'+x.request.log_id,x])).values()]:r.items;
  if(timePreset==='today'&&draftPreset==='today'&&!timeTarget&&!document.activeElement?.closest?.('#taTimeRange')){
   writeTimeBound('taFrom',inputTime(applied.from),applied.from);writeTimeBound('taTo',inputTime(applied.to),applied.to);
  }
  if(live&&(state.selected.size||checkedExport)){
   const current=new Map(state.items.map(x=>[String(x.request.log_id),x.request]));
   const verified=Array.isArray(r.current_selection)?new Set(r.current_selection):null;
   const matches=(row,s)=>row.source_epoch===r.range.source_epoch&&row.revision===s.revision&&row.decision_hash===s.decision_hash;
   if(checkedExport&&checkedExport===state.exportRequest&&checkedExport.body.selection.some(s=>{
    const id=String(s.log_id),row=current.get(id);
    return (verified&&!verified.has(id))||(row&&!matches(row,s));
   }))invalidateExport();
   // A new day starts with an empty draft selection. An issued package has
   // its own immutable selection, which is checked even when the draft is empty.
   if(dayChanged){state.selected.clear();$('taExportConfirm').checked=false}
   for(const [id,selected] of state.selected){
    const row=current.get(String(id));
    const unchanged=row?matches(row,selected):verified?.has(String(id))&&q.check_selection?.includes(selected);
    if(!unchanged){
     state.selected.delete(id);invalidateExport();
    }
   }
  }
  state.loadedPages=next?state.loadedPages+1:pages;state.loadedQuery=tokenQueryIdentity(state.query);
  renderReport(r);$('taUpdated').textContent=(r.available===false?'所选窗口覆盖未知':r.summary.source_complete?'所选窗口采集完整':'所选窗口采集未完整')+' · 实时读取游标 '+time(r.latest_progress?.live_cursor_at)+' · 历史修补游标 '+time(r.latest_progress?.repair_cursor_at)+' · 检测水位 '+time(r.latest_progress?.detected_through)+' · 最近判断提交 '+time(r.latest_progress?.decision_committed_at)+' · 延迟采集完整至 '+time(r.source_complete_through)+' · 响应生成于 '+time(r.generated_at)+'（北京时间）';
  if(liveView)restoreLiveView(liveView,seq);
 }catch(e){if(seq!==state.seq||!state.active)return;if(e?.status===401){state.access=null;invalidateExport();location.href='/login';return}if(e?.name!=='AbortError'){state.reportReadFailed=true;$('taCoverage').textContent=coverageStatus();$('taCoverage').hidden=false;if(!state.items.length)renderList();showError(e?.message||'本地结果不可用');$('taUpdated').textContent='查询失败，不能据此确认无异常';$('taVisibleStatus').textContent='覆盖未知'}}
 finally{if(seq===state.seq){state.abort=null;$('taList').setAttribute('aria-busy','false');$('taNext').disabled=!state.report?.has_more;syncExport()}}
}

// A background refresh replaces the list DOM. Capture the current browser view
// just before publishing the complete replacement snapshot and restore it once
// been published; a late/failed page must never move the operator away from
// the request or detail currently under review.
function captureLiveView(){
 const active=document.activeElement;
 const detail=active?.getAttribute?.('data-ta-detail'),select=active?.getAttribute?.('data-ta-select');
 const index=detail??select,item=index!=null?state.items[Number(index)]:null;
 const focus={id:active?.id||'',kind:detail!=null?'detail':select!=null?'select':'',epoch:item?.request.source_epoch,logID:item?.request.log_id};
 return {x:window.scrollX||0,y:window.scrollY||0,focus};
}
function restoreLiveView(view,seq){
 if(!state.active||!view)return;
 const apply=()=>{
  if(!state.active||seq!==state.seq)return;
  window.scrollTo?.(view.x,view.y);
  const f=view.focus||{},index=state.items.findIndex(item=>item.request.source_epoch===f.epoch&&item.request.log_id===f.logID);
  const el=f.id?$(f.id):index>=0&&f.kind?document.querySelector('[data-ta-'+f.kind+'="'+index+'"]'):null;
  if(el&&typeof el.focus==='function'){try{el.focus({preventScroll:true})}catch{el.focus()}}
 };
 if(typeof requestAnimationFrame==='function')requestAnimationFrame(apply);else apply();
}

const scanTasks={recent:'近期补充读取（不计入完整覆盖）',live:'实时读取',ingest:'延迟封口',repair:'历史修补'};
const taskReasons={source_query:'来源查询失败，旧记录未区分阶段',source_wait:'等待读取槽',source_connection:'获取来源连接',source_execute:'执行来源 SQL',source_receive:'接收来源行',source_decode:'解析来源行',source_unavailable:'读取来源未配置',local_claim:'获取本地任务许可失败',local_commit:'本地提交失败',entry_read:'本地入口读取失败',assessment_failed:'本地检测失败',capacity:'本地容量达到限制'};
function scanError(code){
 if(!code)return '未记录';
 for(const [suffix,label] of [['_timeout','超时'],['_canceled','已取消']]){
  if(code.endsWith(suffix)){const stage=code.slice(0,-suffix.length);return (taskReasons[stage]||reason(stage))+label}
 }
 return taskReasons[code]||reason(code);
}
function taskDurations(t,fields){
 if(!t)return '';
 const values=fields.filter(([k])=>t[k]!=null).map(([k,label])=>label+' '+(Number(t[k])/1000).toLocaleString('zh-CN',{maximumFractionDigits:2})+' ms');
 const count=t.page_limit&&t.source_sql_us?' · 本页 '+whole(t.rows)+' / '+whole(t.page_limit)+' 条 · 估算 '+whole(t.source_bytes||0)+' 字节':t.first_assess_us==null?'':' · 其中首判 '+whole(t.first_assess_rows)+' 笔';
 return values.length?'<small>'+esc(time(t.observed_at)+' 实测 · '+values.join(' · ')+count)+'</small>':'';
}
function repairGapRanges(gaps){
 return gaps.map(g=>time(g.from)+' 至 '+time(g.to)).join('、')+'（结束时刻不含），需专项回补。';
}
function renderSourceTasks(tasks,latestGap){
 if(!Array.isArray(tasks))return '';
 return '<dl>'+tasks.map(t=>{
  const failed=t.status==='failed';
  const stateText=failed?'失败 · '+scanError(t.last_failure_reason):t.status==='success'?'成功':'尚无完成记录';
  const position=t.task==='repair'?'修补游标':t.task==='ingest'?'连续完整至':t.task==='recent'?'本段从 '+time(t.coverage_from)+' 读取至':'实时读取至';
  const at=t.task==='repair'?t.cursor_at:t.through;
  const window=t.window_to>t.window_from?' · 当前窗口 '+time(t.window_from)+' 至 '+time(t.window_to)+'，已读至 '+time(t.cursor_at):'';
  const sweep=t.sweep_to?' · 本轮从 '+time(t.coverage_from)+' 起，完整扫描至 '+time(t.sweep_complete_through)+(t.sweep_complete_through<t.sweep_to?'，待扫至 '+time(t.sweep_to):'，本轮已完成'):'';
  const lastFailure=t.last_failure_at?' · 最近失败 '+time(t.last_failure_at)+' '+scanError(t.last_failure_reason):'';
  const gap=t.task==='repair'&&latestGap?'<br>'+esc('最近一段历史修补未覆盖：'+repairGapRanges([latestGap])):'';
  return '<dt>'+esc(scanTasks[t.task]||t.task)+'</dt><dd'+(failed?' class="ta-warning"':'')+'>'+esc(stateText)+'<br>'+esc(position+' '+time(at)+window+sweep)+gap+'<br>'+esc('最近成功 '+time(t.last_success_at)+lastFailure)+'<br>'+
   taskDurations(t.timing,[['wait_us','等待读取槽'],['source_sql_us','来源读取合计'],['connection_us','获取连接'],['execute_us','执行 SQL'],['receive_us','收行'],['project_us','本地解析'],['claim_us','获取任务许可'],['compute_us','检测计算'],['queue_us','写入排队'],['begin_us','获取写锁'],['body_us','事务执行'],['finish_us','提交或回滚'],['transaction_wait_us','重试等待'],['write_us','本地写入']])+'</dd>';
 }).join('')+'</dl>';
}
function renderEntrySource(h){
 const s=h.entry_source;if(!s)return '';
 const note={source_off:'入口证据模式关闭（MONITOR_NGINX_EVIDENCE_MODE=off）',entry_store_unavailable:'已配置入口证据，但本地证据库未打开'}[s.reason]||
  (s.mode==='pilot'?'入口证据处于试采模式':'入口证据已接入');
 return '<p>'+esc(note)+' · Nginx 采集'+(s.nginx_enabled?'已开启':'已关闭')+'</p>';
}
function startHealthReads(seq){
 const controller=state.healthAbort=new AbortController();
 const got={facts:{status:'pending'},detection:{status:'pending'},notify:{status:'pending'}};
 renderHealth(got);
 for(const [key,path] of [['facts','health'],['detection','detection/health'],['notify','notifications/health'],['access','access']]){
  api(path,undefined,controller).then(value=>({status:'fulfilled',value}),reason=>({status:'rejected',reason})).then(result=>{
   if(seq!==state.seq||!state.active||controller.signal.aborted)return;
   if(result.reason?.status===401){controller.abort();state.abort?.abort();state.access=null;invalidateExport();location.href='/login';return}
   if(key==='access'){
    state.access=result.value||null;
    if(state.access)renderAccess();else $('taExportNote').textContent='导出权限读取失败，暂不可导出';
    syncExport();return;
   }
   got[key]=result;renderHealth(got);
   if(state.report&&!state.reportReadFailed)showCoverage();
  });
 }
}
function showCoverage(){
 const s=state.report.summary;
 const unknown=['facts','detection'].some(k=>!state.health[k]||state.health[k].available===false);
 const el=$('taCoverage');
 el.textContent=(unknown?'健康信息未取得，当前覆盖未知。所选时段报告显示，':'')+coverageStatus();
 el.hidden=false;
 el.setAttribute('data-incomplete',String(unknown||s.source_complete===false||!!s.repair_gaps?.length||!!s.gaps?.includes('normal_fact_retention_limit')));
}
function renderHealth(got){
 state.health={facts:null,detection:null,notify:null,failed:[]};
 for(const key of ['facts','detection','notify']){
  if(got[key].status==='fulfilled')state.health[key]=got[key].value;else state.health.failed.push(key);
 }
 function block(key,id,title,render){const r=got[key];$(id).innerHTML='<h3>'+title+'</h3>'+(r.status==='fulfilled'?(r.value.available===false?'<p class="ta-warning">状态不可用，当前计数未知。'+esc((r.value.gap_reasons||[]).map(reason).join('；'))+'</p>':render(r.value)):r.status==='pending'?'<p>正在查询，当前覆盖未知。</p>':'<p>状态查询失败，当前覆盖未知。</p>')}
 block('facts','taFactsHealth','事实与关联',h=>'<p>'+(h.enabled?'采集已配置启用':'采集未启用')+' · '+(h.source_configured===true?'已接入只读来源':h.source_available?'来源连接可用':'来源不可用或未接入')+'</p><p>扫描至 '+time(h.state?.scan_through)+'<br>完整至 '+time(h.state?.complete_through)+'</p><p>本地事实 '+whole(h.facts)+'；待执行关联复查 '+whole(h.pending_links)+'（含已唯一关联）；已结束复查 '+whole(h.closed_link_reviews)+'；未解决关联 '+whole(h.unresolved_links)+'；窗口待补 '+whole(h.pending_windows)+'</p><p>唯一 / 等待 / 多义 / 冲突 / 已过期：'+whole(h.link_states?.unique??(h.available===true?0:null))+' / '+whole(h.link_states?.waiting??(h.available===true?0:null))+' / '+whole(h.link_states?.ambiguous??(h.available===true?0:null))+' / '+whole(h.link_states?.conflict??(h.available===true?0:null))+' / '+whole(h.link_states?.expired??(h.available===true?0:null))+'</p><p>'+esc((h.gap_reasons||[]).map(reason).join('；'))+'</p>'+renderSourceTasks(h.tasks,h.last_repair_gap)+renderEntrySource(h));
 block('detection','taDetectionHealth','参考与检测',h=>'<p>'+(h.enabled?'检测已配置启用':'检测未启用')+' · '+(h.policy_configured?'规则版本已配置':'规则未配置')+'</p><p>最近完成 '+time(h.state?.last_success_at)+'；'+(h.awaiting_first_assessment!=null?'待首判 '+whole(h.awaiting_first_assessment)+'，待更新 '+whole(h.awaiting_reassessment):'待处理抽样 '+whole(h.pending_sample_count))+'</p><p>有效参考 '+whole(h.active_references)+'；待传播参考变更 '+whole(h.pending_reference_changes)+'；延后任务 '+whole(h.deferred_requests)+'</p><p>检测状态：'+esc(JSON.stringify(h.detection_states||{}))+'；重试原因：'+esc(JSON.stringify(h.retry_reasons||{}))+'</p><p>'+esc(reason(h.state?.last_reason))+'</p><p>'+esc((h.gap_reasons||[]).map(reason).join('；'))+'</p>'+taskDurations(h.timing,[['first_assess_us','本批首判合计'],['entry_us','入口读取'],['claim_us','获取任务许可'],['compute_us','检测计算'],['queue_us','写入排队'],['begin_us','获取写锁'],['body_us','事务执行'],['finish_us','提交或回滚'],['transaction_wait_us','重试等待'],['write_us','本地写入'],['assess_batch_us','整批检测']]));
 block('notify','taNotifyHealth','通知',h=>'<p>'+(h.evaluation_enabled?'通知评估已配置启用':'通知评估关闭')+' · '+(h.delivery_enabled?'实际投递已配置启用':'实际投递关闭')+'</p><p>最近预算日尝试 '+whole(h.state?.budget_used??0)+'；最近评估 '+time(h.state?.last_evaluated_at)+'</p><p>'+esc((h.counts||[]).map(x=>(x.state||x.State)+': '+(x.count??x.Count)).join('；')||'尚无通知记录')+'</p><p>'+esc(reason(h.state?.last_reason))+'</p>');
 if(got.facts.status==='fulfilled'){const h=got.facts.value;$('taFactsHealth').innerHTML+='<details><summary>字段支持、关联原因与来源缺口</summary><div class="ta-table"><table><thead><tr><th>字段</th><th>各状态已知数量</th></tr></thead><tbody>'+Object.entries(h.field_states||{}).map(([key,counts])=>'<tr><td>'+esc(key)+'</td><td>'+Object.entries(counts).map(([k,v])=>esc(fieldStates[k]||k)+': '+whole(v)).join(' / ')+'</td></tr>').join('')+'</tbody></table></div><p>关联：'+esc(JSON.stringify(h.link_reasons||{}))+'</p><p>大小支持：'+esc(JSON.stringify(h.request_length_states||{}))+'</p><p>历史计价：'+esc(JSON.stringify(h.pricing_support||{}))+'</p><p>这里只展示本地已保留事实的字段分布；缺失不是 0。</p></details>'}
 const n=got.notify.status==='fulfilled'?got.notify.value.recent||[]:[];
 $('taNotifications').innerHTML=n.length?'<div class="ta-table"><table><thead><tr><th>创建</th><th>优先级 / 证据</th><th>状态</th><th>尝试 / 下次</th><th>原因</th></tr></thead><tbody>'+n.map(x=>'<tr><td>'+esc(time(x.created_at))+'</td><td>'+esc(x.severity)+' / '+esc(levels[x.evidence_level]||x.evidence_level)+'</td><td>'+esc(x.state)+'</td><td>'+whole(x.attempts)+' / '+esc(time(x.next_at))+'</td><td>'+esc(reason(x.reason))+'</td></tr>').join('')+'</tbody></table></div>':'<p>尚无通知记录，或通知状态不可用。实际发送受独立开关和预算控制。</p>';
}
function renderReport(r){
 const s=r.summary,a=r.analysis;
 const dims=s.unique_candidate_dimensions||{};
 const summaryCount=v=>s.truncated?'未就绪（超出本次汇总预算）':whole(v);
 const p=r.latest_progress;
 const pending=p?.states?.pending??s.unprocessed_requests;
 const sample=p?.sample_count;
 const pendingText=pending==null?'待首判笔数待核':pending>0&&pending===sample?'全部待首判':'待首判 '+whole(pending)+' 笔';
 const archived=s.gaps?.includes('normal_fact_retention_limit');
 const countLabel=archived?'现存':'已采';
 $('taVisibleStatus').textContent=(sample==null?countLabel+'笔数待核':countLabel+' '+whole(sample)+' 笔')+'，'+pendingText;
 const matches=s.matched_results??(state.query.status?a.status_counts?.[state.query.status]:s.observed_results);
 $('taMatches').textContent=matches==null?'匹配笔数待核':'当前筛选匹配 '+whole(matches)+' 笔';
 $('taCandidateCount').textContent=p?.states?.candidate==null?'异常候选数待核':'异常候选 '+whole(p.states.candidate)+' 笔';
 showCoverage();
 const gaps=(s.gaps||[]).filter(g=>g!=='historical_repair_gap').map(reason);
 if(s.repair_gaps?.length)gaps.push('历史修补未覆盖：'+repairGapRanges(s.repair_gaps));
 $('taWindowGaps').textContent=gaps.join('；');
 const statusCount=v=>v==null?'未就绪':whole(v);
 $('taSummary').innerHTML=Object.keys(statuses).map(k=>'<button type="button" data-ta-status="'+k+'">'+esc(statuses[k])+'<b>'+statusCount(a.status_counts?.[k])+'</b></button>').join('')+'<button type="button" data-ta-status="">其它筛选下全部结果<b>'+statusCount(s.observed_results)+'</b></button><p>候选涉及：客户 '+summaryCount(dims.customers)+' / 渠道 '+summaryCount(dims.channels)+' / 实际服务组 '+summaryCount(dims.groups)+' / 模型 '+summaryCount(dims.models)+'。各维度不能相加。</p>';
 const amounts=Object.entries(s.amounts||{});
 if(a.rule_coverage)$('taSummary').innerHTML+='<div><b>查询范围内的规则覆盖</b><dl>'+Object.entries(a.rule_coverage).map(([k,v])=>'<dt>'+esc(rules[k]||k)+'</dt><dd>可分析 '+whole(v[0])+' 条，命中 '+whole(v[1])+' 条</dd>').join('')+'</dl></div>';
 else if(a.rule_coverage===null)$('taSummary').innerHTML+='<p>各规则可判断笔数未就绪（超过本次汇总预算）。</p>';
 if(s.update_pending_requests>0)$('taSummary').innerHTML+='<p>已判消费中 '+whole(s.update_pending_requests)+' 笔待更新，当前按上次结论统计。</p>';
 $('taAmounts').innerHTML=amounts.length?'<div class="ta-table"><table><thead><tr><th>独立核算方法</th><th>主体 / 单位</th><th>有依据的请求数</th><th>金额（最多六位小数）</th><th>精确额度 / 换算单位</th><th>明细</th></tr></thead><tbody>'+amounts.map(([key,v])=>'<tr><td>'+esc(v.method==='input_upper_reference_v1'&&v.method_family==='input_upper_reference_v1'?'旧版参考估计':methods[v.method]||v.method)+'</td><td>'+esc(v.subject)+' / '+esc(v.unit==='quota'?'站内计价单位':v.unit)+'</td><td>'+whole(v.count)+'</td><td title="'+esc(v.amount_fraction)+'">'+esc(fraction(v.amount_fraction))+(v.amount_fraction_high!=null&&v.amount_fraction_high!==v.amount_fraction?' 至 '+esc(fraction(v.amount_fraction_high)):'')+'</td><td>'+esc(v.quota)+' / '+esc(v.quota_per_unit)+'</td><td><button type="button" data-ta-amount="'+esc(key)+'">查看组成请求</button></td></tr>').join('')+'</tbody></table></div>':'<p class="ta-note">'+(s.truncated?'匹配超过 5,000 笔，金额汇总尚未计算。':'当前筛选没有具备核算依据的金额。')+'</p>';
 $('taUnavailable').innerHTML='<p>候选核算覆盖：公式差额 '+summaryCount(a.calculable_candidates?.historical_formula_v1)+' / '+statusCount(s.candidate_requests)+'；参考估计 '+summaryCount(a.calculable_candidates?.input_upper_reference_v1)+' / '+statusCount(s.candidate_requests)+'</p>'+['historical_formula_v1','input_upper_reference_v1'].map(k=>'<button type="button" data-ta-unavailable="'+k+'">'+esc(methods[k])+'：查看不可核算请求</button>').join(' ')+'<ul>'+Object.entries(s.unavailable_by_method_and_reason||{}).map(([k,v])=>'<li>'+esc(k)+'：'+whole(v)+'</li>').join('')+'</ul>';
 const scope=state.query;
 $('taScope').textContent='汇总与列表使用同一筛选。'+(scope.user_id||scope.user_set?' 客户代号 #'+scope.user_id+'。':'')+(scope.group_set&&!scope.group?' 仅未记录服务分组。':'')+(scope.model_set&&!scope.model?' 仅未记录模型。':'')+(scope.channel_set&&!scope.channel_id?' 仅未记录渠道。':'')+(scope.subject?' 已固定金额主体 '+scope.subject+'、单位 '+scope.unit+'、方法 '+methods[scope.method]+'。':'')+(scope.unavailable?' 当前只看不可核算候选。':'')+tokenEntryObservation(r.entry_recent_observations);
 renderList();renderBreakdown();$('taNext').disabled=!r.has_more;$('taNext').textContent=r.has_more?'加载下一页':'当前筛选已无下一页';
}
function tokenEntryObservation(observations){
 if(!observations?.available)return ' 近期入口证据观测状态暂不可用。';
 const windows=observations.windows||[],through=Math.max(0,...windows.map(w=>Number(w.success_through)||0));
 const retry=windows.filter(w=>w.last_state==='deferred'||w.last_state==='source_failed').length;
 return ' 近期入口证据成功读取至 '+time(through)+'；'+retry+' 个小窗口等待重试。此为近期分窗观测，不代表历史连续覆盖。';
}
function coverageStatus(){
 const r=state.report,s=r?.summary,p=r?.latest_progress;
 if(state.reportReadFailed||!s||r.available===false)return '本地报告暂不可用，所选时段覆盖未知。';
 if(s.gaps?.includes('normal_fact_retention_limit')){
  const duration=r.range.to<=s.ordinary_retained_from?'该时段已超出':'所选时段部分超出';
  return duration+'普通逐笔数据的 7 天保留期，仅展示仍保留的记录。';
 }
 if(s.repair_gaps?.length)return '所选时段有历史修补缺口，需专项回补。';
 if(s.source_complete===false){
  if(state.health.facts?.enabled===false)return '采集未启用，所选时段尚未采齐。';
  const through=r.source_complete_through;
  return through>r.range.from&&through<r.range.to?'仍在补采，已封口至 '+time(through):'所选时段尚未采齐，仍在补采。';
 }
 if(s.source_complete!==true||s.status_count_unavailable)return '所选时段覆盖待核。';
 const pending=p?.states?.pending??s.unprocessed_requests;
 if(pending>0)return state.health.detection?.enabled===false?'采集已齐，检测未启用。':'采集已齐，等待首判。';
 if((p?.update_pending_requests??s.update_pending_requests)>0)return '采集已齐，部分结论等待更新。';
 if(s.gaps?.length)return '采集已齐，判断覆盖待核。';
 if(pending!==0)return '采集已齐，判断进度待核。';
 return '采集及首判已完成。';
}
function emptyReason(){
 if(state.reportReadFailed||!state.report)return '本地报告暂不可用，无法核对匹配记录。';
 if(state.report.summary?.gaps?.includes('normal_fact_retention_limit'))return '所选时段没有符合当前筛选的留存记录。';
 if(state.report.latest_progress?.sample_count===0)return '所选时段尚未采集到消费记录。';
 return '当前筛选没有匹配记录。';
}
function tokenQuantities(d={}){
 const observed='日志输入 '+whole(d.recorded_input_tokens)+'；完整输入 '+whole(d.input_tokens)+'；输出 '+whole(d.output_tokens)+'；缓存读取 '+whole(d.cache_read_tokens)+'；缓存写入 '+whole(d.cache_write_tokens)+' Token';
 const comparable=d.comparison_kind==='statistical_reference'&&d.reference_input_tokens!=null&&d.input_difference_tokens!=null;
 return esc(observed)+'<br>来源记录总输入：'+whole(d.recorded_total_input_tokens)+' Token；日志扣费额度：'+whole(d.recorded_quota)+'；历史公式差额：'+whole(d.assessment?.formula_difference_quota)+'<br><small>'+(comparable?'输入参考上界 '+whole(d.reference_input_tokens)+' Token；差值 '+whole(d.input_difference_tokens)+' Token（统计参考差异，待核实）':'对照值 / 差值：不可计算（缺少可靠可比依据）')+'</small>';
}
function tokenUpstream(d){
 if(d.upstream_source==='request_fact'&&d.upstream)return esc(d.upstream)+'<br><small>请求当时的归属</small>';
 const label={local_current_snapshot:'当前渠道快照',local_last_snapshot:'删除前最后快照'}[d.upstream_source];
 if(!d.upstream||!label)return '未知';
 return esc(d.upstream)+'<br><small title="'+esc(d.upstream_observed_at?'快照时间：'+time(d.upstream_observed_at):'快照时间未知')+'">'+label+'；请求时归属未确认</small>';
}
function tokenRequestIdentity(d={}){
 const label=String(d.request_id||'').startsWith('H-')?'请求 ID 摘要':'请求 ID';
 return '<small>'+label+'：'+esc(d.request_id||'未取得')+'</small>';
}
function tokenMissingFields(raw){
 if(raw==null||raw==='')return [{name:'missing_fields',reason:'not_recorded_in_fact'}];
 if(typeof raw==='string'){try{raw=JSON.parse(raw)}catch{return [{name:'missing_fields',reason:'stored_metadata_invalid'}]}}
 if(!Array.isArray(raw))return [{name:'missing_fields',reason:'stored_metadata_invalid'}];
 return raw.map(v=>typeof v==='string'?v:v&&typeof v==='object'&&typeof v.name==='string'?{name:v.name,reason:v.reason||'source_missing'}:{name:'missing_fields',reason:'stored_metadata_invalid'});
}
function tokenRequestSummary(d={},r={}){
 const missing=tokenMissingFields(d.missing_fields).map(v=>typeof v==='string'?v:v.name+': '+v.reason).join('；');
 const association=d.association_reason==='exact_request_evidence_not_found'?'精确请求证据未找到':d.association_reason||'待处理';
 const ruleReasons=(r.rules||[]).map(v=>(rules[v.name]||v.name)+'：'+(v.hit?'命中':v.eligible===false?'无法判断':'未命中')+'；'+tokenRuleExplanation(v)).join('；');
 return tokenRequestIdentity(d)+'<br><small>模型：'+esc(d.model||'未知')+'；路径：'+esc(d.request_path||'缺失')+'；请求大小：'+esc(d.request_length_bytes==null?'缺失':whole(d.request_length_bytes)+' 字节')+'<br>关联：'+esc((d.association_state||'waiting')+' / '+association)+'<br>缺失字段：'+esc(missing||'无已记录缺失项')+'</small><details><summary>字段来源与判断依据</summary><p>'+esc(Object.entries(d.field_sources||{}).map(([k,v])=>k+': '+v).join('；'))+'</p><p>'+esc(ruleReasons||'检测尚未完成')+'</p>'+tokenAcquisitionBody(d)+'<p>参考窗口：'+esc(d.reference_from?time(d.reference_from)+' — '+time(d.reference_through):'尚未形成')+'；样本数：'+esc(d.reference_samples??'未知')+'；'+esc(d.reference_reason||'')+'</p><p>计价快照：'+esc(d.pricing_snapshot||'缺失')+'</p></details>';
}
function tokenAcquisitionBody(d={}){
 const labels={source_not_recorded:'本次已解析源日志未记录',source_replay_required:'待源日志重读',source_capability_unknown:'来源列能力待确认',source_payload_truncated:'源字段读取被截断',source_parse_incomplete:'源字段解析未完成',source_field_not_adapted:'已有字段待适配',source_value_unusable:'来源值不可用',raw_source_missing_contract_available:'原字段未记录，已由计量契约提供操作数',comparable_samples_unavailable:'可比参考不足',comparable_fields_missing:'可比字段未齐'};
 return (d.acquisition||[]).length?'<div class="ta-acquisition"><h4>取数与补取状态</h4><dl>'+d.acquisition.map(g=>'<dt>'+esc(g.name)+'</dt><dd>影响：'+esc((g.rule||'request_provenance').split(',').map(v=>rules[v]||v==='request_provenance'&&'请求来源核验'||v).join('、'))+'；来源：'+esc(g.source)+'；状态：'+esc(labels[g.status]||g.status)+'；'+esc(g.action||g.reason)+'</dd>').join('')+'</dl></div>':'';
}
function tokenRuleExplanation(v={}){
 const operands=Object.entries(v.operands||{}).map(([k,value])=>k+'='+value).join('；');
 const missing=(v.missing_fields||[]).map(x=>x.name+'（'+(x.source||'来源未记录')+'；'+(x.status||x.reason)+'；'+(x.action||'')+'）').join('，');
 return reason(v.reason||v.unsupported_reason||'')+(operands?'；依据：'+operands:'')+(missing?'；待补：'+missing:'');
}
function tokenDecisionLabel(d={},r={}){
 if(r.status==='pending')return statuses.pending;
 const label=assessmentLabels[d.assessment?.state]||detectionStates[d.detection_state]||statuses[resultStatus(r)];
 const outcome=d.assessment?.state==='local_formula_consistent'&&(r.rules||[]).some(v=>v.eligible===false)?label+'；其他规则仍待证据':label;
 return r.update_pending?outcome+'（上次结论，待更新）':outcome;
}
function tokenFactMetadata(h,u,d={}){
 const missing=tokenMissingFields(d.missing_fields??h.missing_fields).map(v=>typeof v==='string'?v:(v.name+':'+v.reason)).join(', ')||'无已记录缺失项';
 const entry=h.entry_event_id||'缺失',length=h.request_length??d.request_length_bytes;
 return '<section class="ta-fact-metadata"><h3>已采集请求证据</h3><dl>'+
  '<dt>Request ID</dt><dd>'+esc(h.request_id||'缺失')+'</dd>'+
  '<dt>来源 epoch / log id / 时间</dt><dd>'+esc((h.source_epoch||'缺失')+':'+(h.log_id||'缺失'))+' / '+esc(time(h.created_at))+'</dd>'+
  '<dt>客户 / 渠道 / 请求模型</dt><dd>'+esc((h.customer_name_snapshot||'客户名称未记录')+'（客户 #'+(h.user_id||'未知')+'） / 渠道 #'+(h.channel_id||'未知')+' / '+(h.model||'缺失'))+'</dd>'+
  '<dt>客户名称来源 / 快照时间</dt><dd>'+esc((h.customer_name_source||'缺失')+' / '+time(h.customer_name_observed_at))+'</dd>'+
  '<dt>请求方法 / 路径</dt><dd>'+esc((h.request_method||'缺失')+' / '+(h.request_path||'缺失'))+'</dd>'+
  '<dt>上游 Request ID / 模型</dt><dd>'+esc((h.upstream_request_id||'缺失')+' / '+(h.upstream_model_name||'缺失'))+'</dd>'+
  '<dt>入口事件 / 节点 / 路径 / 方法 / 状态</dt><dd>'+esc(entry+' / '+(h.entry_node||'缺失')+' / '+(h.entry_route||'缺失')+' / '+(h.entry_method||'缺失')+' / '+(h.entry_status||'缺失'))+'</dd>'+
  '<dt>请求大小 / 含义 / 来源版本 / 采集时间</dt><dd>'+esc(length==null?'缺失':whole(length)+' 字节')+'；'+esc(h.request_length_meaning||d.request_length_meaning||'含义缺失')+'；'+esc(h.request_length_version||d.request_length_source||'来源版本缺失')+'；'+esc(time(h.request_length_observed_at||d.request_length_observed_at))+'</dd>'+
  '<dt>计价快照 / 适配器 / 生效时间</dt><dd>'+esc(h.pricing_adapter||'缺失')+' / '+esc(time(h.pricing_effective_at))+'<pre>'+esc(h.pricing_snapshot||'缺失')+'</pre></dd>'+
  '<dt>请求时路由 / base path / 模型映射快照</dt><dd>'+esc((h.route_snapshot||'缺失')+' / '+(h.base_path_snapshot||'缺失')+' / '+(h.model_mapping_snapshot||'缺失'))+'</dd>'+
  '<dt>缺失字段</dt><dd>'+esc(missing)+'</dd>'+
  '<dt>关联 / 检测状态</dt><dd>'+esc((h.link_state||'pending')+' / '+(detectionStates[h.detection_state]||h.detection_state||'检测排队中'))+'</dd>'+
  '<dt>解析器 / 适配器版本</dt><dd>'+esc((h.parser_version||u?.version||d.parser_version||'缺失')+' / '+(u?.adapter||d.adapter_version||'缺失'))+'</dd>'+
  '<dt>用量字段来源</dt><dd>'+esc(Object.entries(u?.fields||{}).map(([k,v])=>k+'='+(v.kind||'')+':'+(v.state||'')).join(', ')||'见字段来源清单')+'</dd>'+
  '</dl>'+tokenAcquisitionBody(d)+'</section>';
}
function renderList(){
 $('taList').innerHTML=state.items.length?'<div class="ta-table"><table class="ta-request-list"><thead><tr><th class="ta-select-column">选择</th><th>发生时间（北京时间）</th><th>客户账号</th><th>消费日志 ID</th><th>渠道</th><th>模型</th><th>判定结果</th><th>详情</th></tr></thead><tbody>'+state.items.map(({request:h,result:r,display:d={}},i)=>{
 const status=resultStatus(r),hits=(r.rules||[]).filter(rule=>rule.hit);
 const policyNote=Object.hasOwn(assessmentPolicyLabels,r.assessment_policy_status)?assessmentPolicyLabels[r.assessment_policy_status]:'';
 const hitLabels=status==='candidate'?hits.filter(rule=>rule.name!=='telemetry_gap').map(rule=>'<span class="ta-rule-hit">'+esc(rules[rule.name]||rule.name)+'</span>').join(''):'';
 return '<tr><td class="ta-select-column"><input type="checkbox" data-ta-select="'+i+'" '+(!validLogID(h.log_id)||!h.revision?'disabled':'')+(state.selected.has(h.log_id)?' checked':'')+' aria-label="选择第 '+(i+1)+' 条冻结证据"></td>'+
  '<td data-label="发生时间" class="ta-time-cell">'+esc(time(h.created_at))+'</td><td data-label="客户账号">'+esc(d.customer_name||'未知')+'</td><td data-label="消费日志 ID" class="ta-log-id">'+esc(validLogID(h.log_id)?h.log_id:'编号未取得')+'</td>'+
  '<td data-label="渠道">'+esc(d.channel_name||(h.channel_id?'渠道 #'+h.channel_id:'未知'))+'</td><td data-label="模型">'+esc(h.model||'未知')+'</td>'+
  '<td data-label="判定结果" class="ta-result"><span class="ta-decision" data-status="'+status+'" title="'+esc(statuses[status])+'">'+esc(shortStatuses[status])+'</span>'+hitLabels+
  (r.update_pending?'<small>上次结论，待更新</small>':'')+(policyNote?'<small>'+esc(policyNote)+'</small>':'')+'</td>'+
  '<td class="ta-row-open"><button type="button" data-ta-detail="'+i+'" aria-label="查看消费日志 '+esc(h.log_id)+' 详情">详情</button></td></tr>';
 }).join('')+'</tbody></table></div>':'<p class="ta-empty">'+esc(emptyReason())+'</p>';
}
function renderBreakdown(){
 const list=state.report?.analysis.breakdown||[],kind=$('taDimension').value,rows=list.map((v,i)=>({v,i})).filter(x=>x.v.kind===kind),shown=rows.slice(0,state.breakdownLimit);
 $('taBreakdown').innerHTML=shown.length?'<div class="ta-table"><table><thead><tr><th>维度</th><th>已保存请求</th><th>去重候选</th><th>明细</th></tr></thead><tbody>'+shown.map(({v,i})=>'<tr><td>'+esc(kind==='hour'?time(v.key):v.key||'未知')+'</td><td>'+whole(v.requests)+'</td><td>'+whole(v.candidate_requests)+'</td><td><button type="button" data-ta-dimension="'+i+'">按此项下钻</button></td></tr>').join('')+'</tbody></table></div>':'<p class="ta-note">'+esc(state.report?.summary.truncated?'匹配超过 5,000 笔，分组汇总尚未计算。':state.items.length?'该维度没有可展示的分组。':emptyReason())+'</p>';
 $('taBreakdownMore').hidden=shown.length>=rows.length;
}
function closeDetail(){state.detailSeq++;state.detailAbort?.abort();state.detailAbort=null;if($('taDetail')?.open)$('taDetail').close()}
function decisionIntro(status,rulesForRevision,formula={}){
 const hits=rulesForRevision.filter(v=>v.hit&&v.name!=='telemetry_gap');
 const explanation={pending:'已采到这笔消费，正在等待第一次判断。',insufficient:'现有用量或对照资料不足，部分规则还无法判断。',not_hit:hits.length?'本次整体判定未命中。':'本次可判断的规则均未命中。'};
 const individual=status!=='pending'&&hits.length?'单项规则记录为命中：'+hits.map(v=>rules[v.name]||v.name).join('、')+'。':'';
 const detail=status==='candidate'?hits.map(v=>{
  let why=v.reason?reason(v.reason):'';
  if(v.name==='historical_price_difference'&&formula.actual!=null&&formula.recomputed!=null&&formula.delta!=null){
   why='站内扣费 '+whole(formula.actual)+' quota，按历史公式复算 '+whole(formula.recomputed)+' quota，差额 '+whole(formula.delta)+' quota。';
  }
  return '<p><b>'+esc(rules[v.name]||v.name)+'</b>'+(why?' · '+esc(why):'')+'</p>';
 }).join('')||'<p>此修订未记录触发的规则。</p>':'<p>'+esc((explanation[status]||'判定信息待核。')+individual)+'</p>';
 return '<section class="ta-detail-verdict" data-status="'+esc(status)+'"><h4>'+esc(status==='candidate'?'为什么被列为候选':shortStatuses[status]||'判定结果')+'</h4>'+detail+'</section>';
}
async function openDetail(item,revision){
 if(!validLogID(item.request.log_id)){showError('消费编号超出页面整数精度，已停止操作；请通过受控本地接口核对。');return}
 state.detailAbort?.abort();const controller=new AbortController(),seq=++state.detailSeq;state.detailAbort=controller;state.detailItem=item;
 const limited=item.result?.local_source&&!state.access?.is_root;
 $('taUsageLog').hidden=!state.access?.is_root||!item.request.source_epoch;
 $('taDetailTitle').textContent='消费日志 '+item.request.log_id;
 $('taRevisionForm').hidden=limited||!item.request.revision;
 $('taDetailBody').textContent='正在读取冻结证据…';$('taRevision').value=revision||item.request.revision;$('taRevision').max=item.request.revision;
 if(!$('taDetail').open)$('taDetail').showModal();
 $('taDetail').scrollTop=0;
 try{
  if(!limited){
   const r=await api('detection/detail',{source_epoch:item.request.source_epoch,log_id:item.request.log_id,revision:revision||item.request.revision},controller);
   if(seq!==state.detailSeq||!state.active)return;
   if(r.local_evidence)renderMainStoreDetail(r,r.revision===item.request.revision?item.result?.status:undefined);
   else if(r.pending&&!r.evidence)renderPendingDetail(r);
   else if(r.evidence)renderDetail(r);
   else throw Error('冻结证据结构不完整');
  }else $('taDetailBody').innerHTML=decisionIntro(resultStatus(item.result),item.result.rules||[]);
  if(item.display&&(!revision||revision===item.request.revision)){
   const d={...item.display,model:item.request.model};
   $('taDetailBody').insertAdjacentHTML('beforeend','<section><h3>本次列表的计量依据</h3><p>消费日志 ID '+esc(item.request.log_id)+' · '+esc(tokenDecisionLabel(d,item.result))+'</p>'+tokenQuantities(d)+'<p>上游：'+tokenUpstream(d)+'</p>'+tokenRequestSummary(d,item.result)+'</section>');
  }
 }
 catch(e){if(seq!==state.detailSeq||e?.name==='AbortError')return;if(e.status===401){location.href='/login';return}$('taDetailBody').textContent=e.message||'冻结证据不可用'}
 finally{if(seq===state.detailSeq)state.detailAbort=null}
}
function renderPendingDetail(d){
 const h=d.request||{},missing=tokenMissingFields(d.missing_fields).map(v=>typeof v==='string'?v:(v.name+':'+v.reason)).join(', ')||'none';
 $('taDetailBody').innerHTML='<section class="ta-warning"><h3>'+esc(detectionStates[d.detection_state]||d.detection_state||'处理排队中')+'</h3><p>检测尚未完成。以下为已采集的请求事实。</p>'+tokenQuantities(d.display||{})+tokenFactMetadata({...h,missing_fields:d.missing_fields,detection_state:d.detection_state},null,d.display||{})+'<p>关联原因：'+esc(d.association_reason==='exact_request_evidence_not_found'?'精确请求证据未找到':d.association_reason||h.link_reason||'待处理')+'</p><p>字段来源：'+esc(Object.entries(d.display?.field_sources||{}).map(([k,v])=>k+': '+v).join('；'))+'</p><p>规则、参考窗口与样本数：检测尚未完成，尚无本次判断依据。</p></section>';
}
function renderAssessment(a){
 if(!a)return '';
 const row=(label,value)=>'<dt>'+esc(label)+'</dt><dd>'+esc(value??'不可计算')+'</dd>';
 const missingLabel=value=>{
  const [key,...tail]=String(value).split(':'),labels={request_length:'整包请求字节',unique_entry_association:'唯一入口关联',model:'模型',request_path:'请求路径',entry_route_status_or_length_version:'入口路径、状态或长度版本',input_tokens:'输入 Token 语义',completion_tokens:'输出 Token',quota:'实际 quota',pricing_snapshot:'计价快照',saved_formula_not_reproduced:'冻结公式尚不能复算一致',statistical_reference:'统计参考',source_window_incomplete:'来源窗口尚未完整'};
  return (labels[key]||key)+(tail.length?'：'+reason(tail.join(':')):'');
 };
 const range=a.normal_quota_from!=null&&a.normal_quota_to!=null?a.normal_quota_from+' — '+a.normal_quota_to+' quota（按日志输入和冻结计价快照复算）':'不可计算';
 return '<section class="ta-assessment"><h3>'+esc(assessmentLabels[a.state]||'证据状态未知')+'</h3><p>上游真实 Token 与扣账未确认。本地计量差异仅核实日志金额与历史公式之间的差异。</p><dl>'+row('证据等级',levels[a.evidence_level]||a.evidence_level)+row('模型 / 路径',(a.model||'缺少模型')+' / '+(a.request_path||'缺少路径'))+row('输入证据 / 输出 Token',whole(a.input_tokens)+' / '+whole(a.output_tokens))+row('整包 HTTP 请求大小',a.request_length_bytes==null?'缺失':whole(a.request_length_bytes)+' 字节；不是正文大小或输入 Token')+row('本地公式正常范围',range)+row('实际 quota',a.actual_quota)+row('日志计量差额',a.formula_difference_quota==null?'不可计算':a.actual_quota+' − '+a.normal_quota_from+' = '+a.formula_difference_quota)+row('统计输入参考上界',a.reference_input_upper==null?'不可计算':whole(a.reference_input_upper)+' Token；不是真实 Token 上界')+row('输入与统计参考差值',a.reference_input_difference)+row('具体证据缺口',(a.missing_fields||[]).map(missingLabel).join('；')||'本地公式核验所需字段完整；上游扣账证据仍缺失')+'</dl></section>';
}
function renderDetail(d){
 if(d.local_evidence){renderMainStoreDetail(d);return}
 const f=d.evidence,r=f.result,u=f.input.usage,h={...f.input.fact,detection_state:d.assessment?.state||f.input.fact.detection_state||(r.candidate?'candidate':resultStatus(r)==='insufficient'?'evidence_insufficient':'not_hit')},ref=r.reference,price=r.price;
 const row=(a,b)=>'<dt>'+esc(a)+'</dt><dd>'+esc(b==null?'不可计算':b)+'</dd>';
 const fields=Object.entries(u.fields||{});
 const factMetadata=tokenFactMetadata(h,u,d.display||{});
 const stateLabel=tokenDecisionLabel({...d,detection_state:h.detection_state},r);
 $('taDetailBody').innerHTML=decisionIntro(resultStatus(r),r.rules||[])+renderAssessment(d.assessment)+'<p class="ta-warning">'+esc(stateLabel)+'。exact 只说明所述日志事实或公式复算，不认证上游 Token 真值或钱包多扣。</p><dl>'+row('冻结时间 / 修订',time(d.recorded_at)+' / '+d.revision)+row('原判定时间',time(h.created_at))+row('客户 / 渠道','#'+h.user_id+' / #'+h.channel_id)+row('实际服务组 / 模型',h.user_group+' / '+h.model)+row('计量语义',u.semantic+' / '+u.semantic_reason)+row('完整输入 / 输出',whole(u.total_input)+' / '+whole(u.fields?.completion_tokens?.value))+row('整包请求大小',h.request_length==null?'缺失':whole(h.request_length)+' 字节；不是纯正文大小')+row('关联状态',h.link_state+' / '+h.link_reason+' / '+h.evidence_level)+row('检测状态',h.detection_state||'pending')+row('来源与解析版本',u.source+' / '+u.adapter+' / '+u.version)+'</dl><h3>为什么命中，哪些不可判断</h3><div class="ta-table"><table><thead><tr><th>规则</th><th>结果</th><th>证据等级</th><th>原因</th></tr></thead><tbody>'+(r.rules||[]).map(v=>'<tr><td>'+esc(rules[v.name]||v.name)+'</td><td>'+(v.hit?'命中候选':v.eligible?'可用规则未命中':'不可判断')+'</td><td>'+esc(levels[v.evidence_level]||v.evidence_level)+'</td><td>'+esc(tokenRuleExplanation(v))+'</td></tr>').join('')+'</tbody></table></div><h3>冻结参考</h3><dl>'+row('状态 / 原因',ref.status+' / '+reason(ref.reason))+row('参考窗口',time(ref.from)+' — '+time(ref.through))+row('有效样本 / 参考上界',ref.sample_count+' / '+whole(ref.upper))+row('缺少的可比字段',(ref.missing_comparable_fields||[]).join('、')||'无')+row('分阶段检索',(ref.search||[]).map(x=>x.tolerance_bytes+' 字节：读取 '+x.read+'，合格 '+x.eligible+'，渠道 '+x.channels).join('；')||'未检索')+row('样本排除原因',Object.entries(ref.exclusion_reasons||{}).map(([k,n])=>reason(k)+'：'+n).join('；')||'无')+row('语义限制','相同大小不证明相同正文；多个渠道不证明独立供应商。')+'</dl><details><summary>参考样本与版本</summary><pre>'+esc(JSON.stringify(ref,null,2))+'</pre></details><h3>金额与计算依据</h3><dl>'+row('主体 / 单位',price.subject+' / '+price.unit+'；每单位额度 '+price.quota_per_unit)+row('涉及消费（不是损失）',r.actual_quota)+row('按历史公式复算额度',price.supported?price.quota:'不可计算：'+reason(price.reason))+row('日志费用差额',r.formula_difference_quota==null?'不可计算：'+reason(price.reason):r.actual_quota+' − '+price.quota+' = '+r.formula_difference_quota)+row('参考估计损失',r.estimated_loss_quota==null?'不可计算：'+reason(r.estimate_reason):'max(0, '+r.actual_quota+' − '+r.reference_price?.quota+') = '+r.estimated_loss_quota)+row('估计假设',r.estimate_reason)+row('动态计价',price.tier?'当前档位 '+price.tier+'；参考档位 '+(r.reference_price?.tier||'不可计算'):'见冻结价格支持范围；缺条件不套普通公式')+'</dl><p>OpenAI 输入已含缓存读取子量，Anthropic 原生输入按已确认分类合并，不重复加缓存。金额按冻结计价版本计算；动态表达式遵循来源的浮点运算和舍入，直接差额与参考估计分别列示。</p><details><summary>原始白名单值、存在性与冻结操作数</summary><div class="ta-table"><table><thead><tr><th>字段</th><th>状态</th><th>值</th><th>来源</th></tr></thead><tbody>'+fields.map(([k,v])=>'<tr><td>'+esc(k)+'</td><td>'+esc(fieldStates[v.state]||v.state)+'</td><td>'+esc(v.state==='valid'?v.value:'不可用')+'</td><td>'+esc(v.source||u.source)+'</td></tr>').join('')+'</tbody></table></div>'+contractOperandsBody(u)+'<pre>'+esc(JSON.stringify({policy:f.policy,price:r.price,reference_price:r.reference_price,entry:f.input.entry,hmac_refs:f.input.hmac_refs,decision_hash:d.decision_hash},null,2))+'</pre></details><details class="ta-detail-evidence"><summary>请求来源与身份</summary>'+factMetadata+'</details><h3>仍无法确认</h3><p>'+esc((r.gaps||[]).concat(ref.gaps||[]).map(reason).join('；')||'当前规则没有额外字段缺口，仍不代表确认上游多扣。')+'</p>';
}

function renderVendorReceipts(vendor,row){
 const debit=vendor?.supplier_debit,count=vendor?.official_count;
 const value=(e,verified,missing)=>e?.state==='verified'?verified:e?.state==='ambiguous'?'同一请求标识对应多笔消费，无法唯一归属':e?.state==='conflict'?'同次凭证互相矛盾，待核实':missing;
 const refs=e=>(e?.references||[]).map((ref,i)=>row('原始凭证 SHA-256',ref)+row('关联依据 SHA-256',e.binding_references?.[i])).join('');
 return '<h3>同一请求的外部凭证</h3>'+(vendor?'<p>已导入的数值来自管理员核对的逐请求凭证。</p>':'')+'<dl>'+
  row('供应商逐请求实际扣账',value(debit,(debit?.amount??'')+' '+(debit?.unit||''),'缺少能精确关联本次请求的供应商扣账凭证'))+refs(debit)+
  row('官方输入计数',value(count,whole(count?.input_tokens)+' Token','缺少能精确关联本次请求的官方计数'))+refs(count)+'</dl>';
}

function renderFixedEvals(cases,row){
 if(!cases?.length)return '<h3>固定内容 Eval</h3><p>没有与该模型、协议匹配的自建测试档案。</p>';
 const usage=(label,u)=>u?row(label+'普通输入 / 缓存读 / 缓存写',[u.uncached_input,u.cache_read,u.cache_write].map(whole).join(' / '))+
  row(label+'缓存写入 5 分钟 / 1 小时',[u.cache_write_5m,u.cache_write_1h].map(whole).join(' / '))+
  row(label+'总输入 / 输出',[u.total_input,u.output].map(whole).join(' / ')):'';
 return '<h3>固定内容 Eval</h3><p>以下记录来自独立的自建请求，供核对计量方式。</p>'+cases.map(c=>
  '<details><summary>'+esc(c.case_id)+' · '+esc(c.model)+' · 最终输入 '+esc(whole(c.final?.total_input))+'</summary><dl>'+
  row('测试时间',c.tested_at)+row('协议 / 响应',c.protocol+' / '+(c.stream?'流式':'非流式'))+
  row('请求 / 文本字节',[c.request_bytes,c.text_bytes].map(whole).join(' / '))+
  row('消息数 / 输出上限',whole(c.message_count)+' / '+whole(c.max_tokens))+
  row('System / 工具',(c.has_system?'有':'无')+' / '+(c.has_tools?'有':'无'))+
  (c.stream?row('开始 / 更新 / 结束事件数',[c.message_start,c.message_delta,c.message_stop].map(whole).join(' / ')):'')+
  usage('开始',c.start)+usage('最终',c.final)+row('固定输入 SHA-256',c.request_sha256)+row('归档响应 SHA-256',c.response_sha256)+'</dl></details>').join('');
}

function renderMainStoreDetail(d,listStatus){
 const snap=d.frozen||d,assessment=snap.assessment||{},usage=snap.usage||{},entry=snap.entry||{};
 const row=(k,v)=>'<dt>'+esc(k)+'</dt><dd>'+esc(v??'未取得')+'</dd>';
 const ref=assessment.reference||{},price=usage.fields||{};
 const rs=Array.isArray(d.rules)?d.rules:d.revision===0?Object.entries(assessment).map(([code,status])=>({code,status})):[];
 const ruleNames={input_amplification:'input_inflation',price_difference:'historical_price_difference',data_gap:'telemetry_gap'};
 const checks=rs.map(r=>({name:ruleNames[r.code]||r.code,eligible:r.status==='hit'||r.status==='clear',hit:r.status==='hit',reason:r.reason,level:r.level}));
 // Older handlers may omit status. Use the same listed revision when present;
 // a rule in an ordinary observation cannot establish a published candidate.
 const fallback=d.pending?'pending':d.candidate===true?'candidate':
  !checks.length||rs.some(v=>v.status==='unavailable'||(v.code==='data_gap'&&v.status==='hit'))?'insufficient':'not_hit';
 const status=Object.hasOwn(statuses,d.status)?d.status:Object.hasOwn(statuses,listStatus)?listStatus:fallback;
 const evidence=checks.map(v=>row(rules[v.name]||v.name,(v.hit?'命中':v.eligible?'未命中':'不可判断')+
   (v.level?' · '+(levels[v.level]||v.level):'')+(v.reason?' · '+reason(v.reason):''))).join('');
 const interval=(d.estimate_low_quota!=null&&d.estimate_high_quota!=null)?whole(d.estimate_low_quota)+' 至 '+whole(d.estimate_high_quota):'不可计算';
 const policy=snap.rule_config;
 const policyRows=policy
   ?row('输入计量放大阈值',whole(policy.min_input)+' Token，参考上界的 '+whole(policy.input_multiple)+' 倍')+
    row('历史对照最低样本数',whole(policy.min_historical))+row('冻结计价版本',policy.pricing_version)
   :row('判定阈值','此修订未记录');
 const quantities=row('完整输入 / 输出',whole(usage.total)+' / '+whole(usage.output))+row('缓存读取 / 写入',whole(usage.read)+' / '+whole(usage.write));
 const amounts=row('涉及消费（quota）',whole(d.actual_quota))+row('历史公式复算（quota）',whole(assessment.recomputed_quota))+row('直接公式差额（quota）',whole(d.formula_difference_quota))+row('条件估算区间（quota）',interval);
 const reference=row('版本 / 样本数',(d.reference_version||'未知')+' / '+whole(ref.count))+row('中位数 / 上界',whole(ref.median)+' / '+whole(ref.high));
 const missing=[...(assessment.gaps||[]),...checks.filter(v=>!v.eligible).map(v=>v.reason||rules[v.name]||v.name)];
 $('taDetailBody').innerHTML=decisionIntro(status,checks,{actual:d.actual_quota,recomputed:assessment.recomputed_quota,delta:d.formula_difference_quota})+'<h3>实际用量与历史核算</h3><dl>'+quantities+amounts+
  row('主体 / 单位',(d.subject||'未知')+' / '+(d.unit==='quota'?'站内计价单位':d.unit||'未知'))+row('每单位额度',whole(d.quota_per_unit))+
  row('估算方法 / 缺口',(assessment.loss_method||'未记录')+' / '+(d.reason||assessment.loss_reason?reason(d.reason||assessment.loss_reason):'未记录'))+'</dl>'+
  '<h3>冻结参考与证据缺口</h3><dl>'+reference+row('判定与关联缺口',[...new Set(missing)].map(reason).join('；')||entry.status||entry.state||'未记录')+'</dl>'+
  renderVendorReceipts(snap.vendor,row)+renderFixedEvals(d.fixed_evals,row)+
  '<details class="ta-detail-evidence"><summary>各项规则、修订与来源</summary><dl>'+evidence+row('来源 / 消费编号',d.source_epoch+' / '+d.log_id)+
  row('请求发生 / 判断时间',time(d.created_at)+' / '+time(d.recorded_at))+row('修订 / 规则版本',d.revision+' / '+(d.rules_version||'未记录'))+
  policyRows+row('入口字节（整包）',whole(entry.request_length??entry.request_bytes))+'</dl></details>'+
  '<details><summary>复算用量、历史价格、入口和参考明细</summary><pre>'+esc(JSON.stringify({usage,entry,assessment,fields:price},null,2))+'</pre></details>';
}

const riskRequests=new WeakMap();
window.tokenMeterRiskLabels=async function(container,from,to){
 if(!container||!Number.isSafeInteger(from)||!Number.isSafeInteger(to)||from<=0||to<=from||to-from>90*86400)return;
 const nodes=[...container.querySelectorAll('[data-tm-channel],[data-tm-model]')];
 const channels=[...new Set(nodes.map(n=>Number(n.dataset.tmChannel)).filter(n=>Number.isSafeInteger(n)&&n>0))];
 const models=[...new Set(nodes.map(n=>n.dataset.tmModel).filter(Boolean))];
 if(!nodes.length||channels.length+models.length>800)return;
 const key=JSON.stringify([from,to,channels,models]),last=riskRequests.get(container);
 const render=data=>{for(const n of nodes){const count=n.dataset.tmChannel?data.channels[n.dataset.tmChannel]:data.models[n.dataset.tmModel];n.textContent=count?'计量候选 '+count:''}};
 if(last?.key===key&&Date.now()-last.at<30000){if(last.data)render(last.data);else if(last.pending)last.pending.then(data=>{if(data)render(data)});return}
 last?.abort.abort();const abort=new AbortController(),req={key,at:Date.now(),abort};riskRequests.set(container,req);
 req.pending=api('risk-markers',{from,to,channels,models},abort).catch(()=>null);
 const data=await req.pending;if(data&&riskRequests.get(container)===req){req.data=data;render(data)}
};
function renderAccess(){
 const a=state.access,old=$('taTarget').value;
 if($('taExactSearch'))$('taExactSearch').hidden=!(a.is_root&&a.csrf_token);
 $('taTarget').innerHTML='<option value="">选择已授权供应商范围</option>'+(a.export_targets||[]).map(t=>'<option value="'+esc(t.id)+'">'+esc(t.id)+' · 渠道 '+esc(t.channel_ids.join(', '))+'</option>').join('');
 if((a.export_targets||[]).some(t=>t.id===old))$('taTarget').value=old;syncExport();
}
function invalidateExport(){state.exportSeq++;state.exportAbort?.abort();state.exportAbort=null;state.receipt=null;state.exportRequest=null;$('taExportResult').textContent=''}
function exportGrant(a,t){return a?.is_root&&a?.export_enabled&&a?.export_configured&&a?.csrf_token&&t?JSON.stringify([a.csrf_token,t.id,t.source_epoch,t.from,t.to,t.channel_ids,t.allow_customer_pricing]):''}
function syncExport(){
 if(!$('taCreateExport'))return;
 const a=state.access,t=a?.export_targets?.find(v=>v.id===$('taTarget').value),count=state.selected.size,grant=exportGrant(a,t),previous=state.exportRequest;
 if(previous&&a&&previous.grant!==grant){
  invalidateExport();$('taExportConfirm').checked=false;$('taExportResult').textContent='供应商授权已变化，请重新确认导出范围。';
 }else if(previous&&!exportRangeMatches(previous,state.query)){
  invalidateExport();
 }else if(state.receipt&&!(Number(state.receipt.expires_at)>Date.now()/1000)){
  invalidateExport();$('taExportResult').textContent='导出回执已到期，请重新生成。';
 }
 $('taCustomerPrices').disabled=!t?.allow_customer_pricing;if(a&&!t?.allow_customer_pricing)$('taCustomerPrices').checked=false;
 $('taCreateExport').disabled=!!state.abort||!!state.exportAbort||!grant||!count||count>(a?.max_requests||100)||!$('taExportConfirm').checked;
 $('taDownloadExport').disabled=!!state.exportAbort||!grant||!state.receipt;
 $('taExportNote').textContent=(!a?'权限尚未读取':!a.is_root?'只有超级管理员可生成和下载':!a.export_enabled?'导出开关关闭':!a.export_configured?'供应商导出范围尚未配置':'仅生成本地脱敏包，不自动外发')+'。已选择 '+count+' 条冻结修订；每包最多 '+(a?.max_requests||100)+' 条，保留一小时。'+(t?'授权时段 '+time(t.from)+' — '+time(t.to)+'。':'');
 if(state.receipt&&previous&&previous.body.from!==state.query?.from){
  $('taExportNote').textContent+=' 已生成包的时段为 '+time(previous.body.from)+' 至 '+time(previous.body.to)+'，共 '+whole(previous.body.selection.length)+' 条。';
 }
}
function exportRangeMatches(request,query){
 const {body}=request;
 if(!query||body.source_epoch!==query.source_epoch)return false;
 if(request.today&&query.timePreset==='today')return query.from>=body.from&&query.to>=body.to;
 return body.from===query.from&&body.to===query.to;
}
async function createExport(){
 if($('taCreateExport').disabled)return;
 const q={target_id:$('taTarget').value,source_epoch:state.query.source_epoch,from:state.query.from,to:state.query.to,include_customer_pricing:$('taCustomerPrices').checked,selection:[...state.selected.values()]};
 const signature=JSON.stringify(q);
 if(!state.exportRequest||state.exportRequest.signature!==signature){
  const target=state.access.export_targets.find(t=>t.id===q.target_id);
  state.receipt=null;
  state.exportRequest={signature,today:state.query.timePreset==='today',grant:exportGrant(state.access,target),body:{...q,request_id:crypto.randomUUID()}};
 }
 const controller=new AbortController(),seq=++state.exportSeq;state.exportAbort=controller;syncExport();$('taExportResult').textContent='正在生成受控本地证据包…';
 try{const r=await api('exports',state.exportRequest.body,controller,state.access.csrf_token);if(seq!==state.exportSeq||!state.active)return;state.receipt=r;$('taExportResult').textContent='已生成 '+r.count+' 条，'+r.bytes+' 字节；到期 '+time(r.expires_at)+'；SHA256 '+r.sha256+'。请核对后下载。'}
 catch(e){if(seq===state.exportSeq&&e.name!=='AbortError')$('taExportResult').textContent=e.message||'导出失败'}
 finally{if(seq===state.exportSeq){state.exportAbort=null;syncExport()}}
}
async function downloadExport(){
 syncExport();
 if($('taDownloadExport').disabled)return;
 const controller=new AbortController(),seq=++state.exportSeq;state.exportAbort=controller;syncExport();
 try{
  const r=await fetch('/anomalies/token/exports/'+state.receipt.id+'/download',{method:'POST',headers:{Accept:'application/zip','Content-Type':'application/json','X-Monitor-Token-CSRF':state.access.csrf_token},body:'{}',cache:'no-store',credentials:'same-origin',signal:controller.signal});
  if(!r.ok){
   const j=await r.json().catch(()=>({}));
   if(seq!==state.exportSeq||!state.active)return;
   if([401,403,404,409,410].includes(r.status)){
    invalidateExport();syncExport();$('taExportResult').textContent=j.error||'此回执已无法下载';return;
   }
   throw Error(j.error||'下载失败');
  }
  const blob=await r.blob();if(seq!==state.exportSeq||!state.active)return;
  syncExport();if(seq!==state.exportSeq||!state.access||!state.receipt)return;
  if(blob.size>state.access.max_bytes||!r.headers.get('Content-Type')?.includes('application/zip'))throw Error('下载包格式或体积不符合限制');
  const href=URL.createObjectURL(blob),link=document.createElement('a');link.href=href;link.download='token-evidence-'+state.receipt.id.slice(0,16)+'.zip';link.click();setTimeout(()=>URL.revokeObjectURL(href),1000);$('taExportResult').textContent='脱敏包已下载；请按授权范围人工核对后使用。';
 }catch(e){if(seq===state.exportSeq&&e.name!=='AbortError')$('taExportResult').textContent=e.message||'下载失败'}
 finally{if(seq===state.exportSeq){state.exportAbort=null;syncExport()}}
}
window.TokenAnomalyFormatting={whole,fraction,parseTime,resultStatus};
})();
