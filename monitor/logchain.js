(function(){
'use strict';

// 客户排障（tab-logchain）。回答"某客户某条请求走了哪个上游、上游返回了什么错"。
//
// 使用现有只读排障接口，都在 view 组（管理员）：
//   GET /logchain/requests  逐条明细（查生产 logs，含 type=5）
//   GET /logchain/filters   下拉取值（只读本地 channel_snaps）
//   POST /logchain/investigations  受控异步排障，敏感输入只在请求体中传递
//
// 默认看错误 + 全部异常（anomaly=err_anom）：本页定位是“问题清单”，不是全量请求流水。
// 错误、流故障、客户端断连和交付/计费异常都应默认可见；需要单看某类时再切换范围。

const lc={
  inited:false,
  // CloudWatch 按需证据。cloudWatchEnabled 由后端回传，决定是否显示按钮。
  //
  // cwState 按行 id 存各自的查询结果：展开多行时若共用一份状态，
  // 后查的会把先查的结果顶掉，页面上就会把 A 请求的证据显示在 B 请求下面。
  // 用 Map 而不是写回 row：行会被 render 整体重建，挂在行上会连同结果一起丢。
  cloudWatchEnabled:false,
  cwState:new Map(),
  cwSequence:0,
  // 已应用的查询范围：起止日期 + 起止分钟，四者都包含在内。
  // date/toDate 相同即单日；不同即跨日（客户常给“昨晚 22:40 到今早 09:15”）。
  date:'',            // 开始日期 YYYY-MM-DD（CST），空=今天
  toDate:'',          // 结束日期 YYYY-MM-DD（CST），空=跟随 date
  fromTime:'00:00',    // 已应用的开始分钟（包含）
  toTime:'23:59',      // 已应用的结束分钟（包含）
  timeDirty:false,     // 控件里有尚未点“查询”应用的范围草稿
  // scope 查看范围，互斥单选。默认 err_anom，避免只看 type=5 而漏掉消费异常。
  //   error        上游返回错误（type=5）
  //   stream       流真的出故障：timeout / scanner_error / panic / ping_fail 及未见过的新取值
  //   client_gone  零输出且等待超过 3 秒后断连，**独立一档**
  //   billing      扣费未交付、未交付未扣费，或交付未扣费
  //   anomaly_all  流故障、异常协议终态、拒绝、需核查的断连及消费异常
  //   err_anom     错误 + 全部异常（本页能查到的全部问题）
  //
  // 纯断连单独筛选；同一行的协议失败、流错误与消费异常独立判定。
  //
  // 没有"全部请求"这一档：本页定位是问题清单，正常请求不看。
  // 要看全量流水去「用户用量」，那才是它的职责。
  scope:'err_anom',
  // asc=false 为时间倒序（最新在上，默认）。排障最常看"刚刚发生了什么"。
  // 切换方向后必须重新从第一页取：游标是沿方向前进的，沿用旧游标会翻到反方向。
  asc:false,
  filters:{group:'',domain:'',channel_id:'',model:'',user_id:'',username:'',token_name:'',token_id:'',endpoint:'',stream:'',request_id:'',keyword:''},
  rows:[],hasMore:false,nextBeforeTs:0,nextBeforeID:0,
  // scopeEcho 是后端回显的生效范围（时间窗、limit 等），与上面的 scope（查看范围）
  // 是两件事。曾经两者同名，后者静默覆盖前者，默认查看范围直接丢失。
  blindSpots:[],scopeEcho:null,note:'',enrichError:'',edgeEvidenceError:'',correlationError:'',attribution:null,evidenceMode:'off',evidenceVerified:false,evidenceCoverage:null,
  // radius 是后端的影响面判读（「看范围」层），**只覆盖单次请求返回的那一页**。
  // radiusStale 在点过「加载更早的记录」后置为 true：那之后 lc.rows 是累积的
  // （第三页时表格 150 行），而 radius 只描述最后一页的 50 行，两个数字摆在
  // 同一屏上会自相矛盾。此时隐藏影响面并说明原因——宁可不给结论，
  // 也不给一个与表格对不上的结论。
  // 不在前端自行重算：判据会变成两份实现，迟早漂。
  // 也不让后端算全筛选范围：那需要另发一条聚合 SQL，多占一次 usageDetailGate
  // （容量 1，与客户 Portal 日志查询共用），排障是内部功能不得挤占客户功能。
  radius:null,radiusStale:false,
  // 仅稳定性渠道诊断跳转携带。它描述稳定性原范围，不参与当前页计数；
  // 用户手动改变任何查询条件后立即清除，避免旧指标冒充新范围。
  diagnosisContext:null,
  opts:null,optsLoadedAt:0,optsLoading:false, // /logchain/filters 短缓存；重新进页会按 TTL 刷新
  loading:false,abort:null,generation:0,refreshTimer:null,generatedAt:0,throughTs:0,lagSeconds:0,targetTs:0,requestedThroughTs:0,coverageComplete:null,coverageStatus:'',coverageNote:'',
  active:false,requiresManualQuery:false,navigationSignature:null,paged:false,querySnapshot:null,displayedQuery:'',
  expanded:new Set()
};

// 查看范围的合法取值。跨页传入时按此校验，拼错的值不接受（否则会静默落到默认，
// 而人以为自己筛的是别的东西）。前四项映射到后端 anomaly 参数，见 scopeQuery。
const SCOPES=['error','stream','response_failed','response_incomplete','refusal','client_gone','billing','anomaly_all','err_anom'];

const $=id=>document.getElementById(id);
const onDemandMinutes=Number($('tab-logchain')?.dataset?.logchainOnDemandMinutes)||0;
const esc=s=>String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const nfmt=n=>{
  // Quota is serialized as a decimal string so large int64 source values do
  // not lose precision when they cross the browser JSON boundary.
  if(typeof n==='string'&&/^-?\d+$/.test(n))return n.replace(/\B(?=(\d{3})+(?!\d))/g,',');
  return (+n||0).toLocaleString('zh-CN');
};
const usd=n=>{n=+n||0;return '$'+(n===0||Math.abs(n)>=.01?n.toFixed(2):n.toFixed(4))};

// 时间一律按 Asia/Shanghai 呈现，与后端 CST 自然日口径一致，避免跨时区误读。
const hhmm=ts=>ts?new Date(ts*1000).toLocaleTimeString('zh-CN',{hour12:false,timeZone:'Asia/Shanghai',hour:'2-digit',minute:'2-digit'}):'—';
const hhmmss=ts=>ts?new Date(ts*1000).toLocaleTimeString('zh-CN',{hour12:false,timeZone:'Asia/Shanghai',hour:'2-digit',minute:'2-digit',second:'2-digit'}):'—';
const fullTime=ts=>ts?new Date(ts*1000).toLocaleString('zh-CN',{hour12:false,timeZone:'Asia/Shanghai'}):'—';
const cstMinuteFormat=new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hourCycle:'h23'});
const cstMinute=date=>{
  const p=cstMinuteFormat.formatToParts(date);
  const v=t=>p.find(x=>x.type===t)?.value||'';
  return {date:`${v('year')}-${v('month')}-${v('day')}`,time:`${v('hour')}:${v('minute')}`};
};
const cstToday=()=>cstMinute(new Date()).date;
const shiftDate=(d,delta)=>{
  // 用 UTC 正午做基准做日期加减，避开夏令时/时区把日期推错一天。
  const [y,m,dd]=d.split('-').map(Number);
  const t=new Date(Date.UTC(y,m-1,dd,12,0,0));
  t.setUTCDate(t.getUTCDate()+delta);
  return t.toISOString().slice(0,10);
};
const dur=sec=>{const s=+sec||0;return s<=0?'—':(s<60?s+'s':Math.floor(s/60)+'m'+(s%60)+'s')};

// ═══════════ 激活与跨页上下文 ═══════════

window.logChainActivate=function(){
  if(!lc.inited)init();
  lc.active=true;
  loadFilterOptions();
  const context=window.monitorNavigationContext?.()||{};
  const signature=JSON.stringify(Object.entries(context).sort(([a],[b])=>a.localeCompare(b)));
  // Sidebar navigation clears the hash context. Returning without a new
  // preset is not a manual query and must retain the Token prefill gate.
  const navigationChanged=Object.keys(context).length>0&&signature!==lc.navigationSignature;
  if(navigationChanged){
    lc.navigationSignature=signature;
    lc.meterReview=null;
    applyNavigationContext();
    lc.requiresManualQuery=context.preset==='token_local_review'||context.preset==='group_governance';
  }
  if(lc.requiresManualQuery){
    ++lc.generation;lc.abort?.abort();lc.abort=null;lc.loading=false;lc.rows=[];lc.scopeEcho=null;lc.note='跨页证据入口仅预填筛选，未查询生产日志。核对范围后可手动使用现有排障。';render();renderStatus(lc.note);return;
  }
  if(onDemandMinutes){
    if(navigationChanged)queryAfterFilterChange();else renderStatus();
    return;
  }
  if(navigationChanged&&Object.keys(context).length)load();else refreshList();
  scheduleRefresh();
};

// 离开页面时立即释放正在等待/占用的共享查询槽位。generation 先递增，保证 abort
// 触发的旧请求即使稍后进入 catch/finally，也无权改写当前页面状态。
window.logChainDeactivate=function(){
  if(!lc.inited)return;
  lc.active=false;
  closeStandaloneInvestigation(true);
  ++lc.generation;
  lc.abort?.abort();
  lc.abort=null;
  lc.loading=false;
  if(lc.refreshTimer){clearTimeout(lc.refreshTimer);lc.refreshTimer=null}
  render();
};

function scheduleRefresh(){
  if(lc.refreshTimer)clearTimeout(lc.refreshTimer);
  lc.refreshTimer=null;
  if(onDemandMinutes||!lc.active||lc.requiresManualQuery||document.hidden||$('tab-logchain')?.hidden)return;
  lc.refreshTimer=setTimeout(()=>{
    lc.refreshTimer=null;
    refreshList();
    scheduleRefresh();
  },30000);
}

function refreshPauseReason(){
  if(onDemandMinutes)return '纯按需模式，点击查询更新列表';
  if(lc.requiresManualQuery)return '仅预填，点击查询后才会自动更新';
  if([...lc.cwState.values()].some(s=>s.loading))return '排障任务执行中，列表自动刷新暂停';
  if(lc.expanded.size)return '正在查看详情，列表自动刷新暂停';
  if(lc.paged)return '正在浏览分页，保留当前快照；查询可返回最新结果';
  return '';
}
function refreshList(){
  if(onDemandMinutes||!lc.active||lc.requiresManualQuery||document.hidden||$('tab-logchain')?.hidden)return;
  if(refreshPauseReason()){renderStatus();return}
  // Focus and visibility often fire together. A request already using the
  // shared Portal detail lane satisfies that activation; do not churn it.
  if(lc.loading)return;
  return load(false,true);
}
function querySnapshot(){
  return {date:lc.date,toDate:lc.toDate,fromTime:lc.fromTime,toTime:lc.toTime,
    timeDirty:lc.timeDirty,filters:{...lc.filters},scope:lc.scope,asc:lc.asc,diagnosisContext:lc.diagnosisContext};
}

// logChainOpen 供其它页跳进来用（如用户用量的客户详情 → 排障）。
window.logChainOpen=function(context){lc.navigationSignature=null;window.monitorNavigate?.('logchain',context||{})};

// 跨页诊断入口都必须从一组干净筛选开始。集中维护字段清单，避免新增筛选项时
// 只修了渠道诊断或客户诊断其中一处，另一处继续偷偷继承旧值。
function emptyNavigationFilters(overrides){
  return {...{group:'',domain:'',channel_id:'',model:'',user_id:'',username:'',token_name:'',token_id:'',endpoint:'',stream:'',request_id:'',keyword:''},...(overrides||{})};
}

function applyNavigationContext(){
  const c=window.monitorNavigationContext?.()||{};
  if(!Object.keys(c).length)return false;
  let changed=false;
  if(c.preset==='group_governance'){lc.filters=emptyNavigationFilters();lc.scope='err_anom';lc.diagnosisContext=null;changed=true}
  if(c.preset==='token_local_review'&&/^[1-9]\d*$/.test(String(c.user_id||''))){
    const exact=/^[1-9]\d{0,18}$/.test(String(c.meter_log_id||''))&&c.meter_epoch&&/^\d\d:\d\d$/.test(c.time||'');
    if(exact){lc.meterReview={id:String(c.meter_log_id),epoch:String(c.meter_epoch)}}
    lc.filters=emptyNavigationFilters({user_id:String(c.user_id),channel_id:/^[1-9]\d*$/.test(String(c.channel_id||''))?String(c.channel_id):'',model:String(c.model||'')});lc.scope='all';lc.date=/^\d{4}-\d\d-\d\d$/.test(c.date||'')?c.date:cstToday();lc.toDate=lc.date;lc.fromTime=exact?c.time:'00:00';lc.toTime=exact?c.time:'23:59';lc.timeDirty=false;lc.asc=false;lc.diagnosisContext=null;syncControls();return true;
  }
  // 客户维护“去排障”是一个完整预设，不是往当前筛选上追加 user_id。
  // 每次都恢复今天全天、全部问题、最新在上，并清掉其他筛选；即使重复进入
  // 同一个用户也返回 true，强制重新查询，避免继续展示上一次的旧结果。
  const diagnosisUser=String(c.user_id||'');
  const customerDiagnosis=c.preset==='customer_diagnosis'&&/^\d+$/.test(diagnosisUser)&&+diagnosisUser>0;
  if(customerDiagnosis){
    const desired=emptyNavigationFilters({user_id:diagnosisUser});
    for(const [key,value] of Object.entries(desired))lc.filters[key]=value;
    const today=cstToday();
    lc.scope='err_anom';lc.date=today;lc.toDate=today;lc.fromTime='00:00';lc.toTime='23:59';lc.timeDirty=false;lc.asc=false;
    lc.diagnosisContext=null;
    syncControls();
    return true;
  }
  // 稳定性“查看不稳定原因”必须得到一张干净的渠道问题清单，不能继承上一次
  // 客户/令牌/模型等筛选。只接受正整数渠道，避免坏链接扩大成全渠道查询。
  const diagnosisChannel=String(c.channel_id||'');
  const channelDiagnosis=c.preset==='channel_diagnosis'&&/^\d+$/.test(diagnosisChannel)&&+diagnosisChannel>0;
  if(!channelDiagnosis)lc.diagnosisContext=null;
  if(channelDiagnosis){
    const desired=emptyNavigationFilters({channel_id:diagnosisChannel});
    for(const [key,value] of Object.entries(desired)){
      if(lc.filters[key]!==value){lc.filters[key]=value;changed=true}
    }
    const finite=v=>v!==''&&v!=null&&Number.isFinite(+v)&&+v>=0?+v:null;
    const count=v=>{const n=finite(v);return n!=null&&Number.isInteger(n)?n:null};
    const fromTs=count(c.stability_from_ts),toTs=count(c.stability_to_ts),
      requests=count(c.stability_requests),problems=count(c.stability_problems),
      anomaly=count(c.stability_anomaly),failed=count(c.stability_failed),
      stability=finite(c.stability_rate);
    const validContext=fromTs>0&&toTs>fromTs&&requests!=null&&problems!=null&&anomaly!=null&&failed!=null&&
      problems===anomaly+failed&&problems<=requests&&
      (stability==null||(stability>=0&&stability<=100));
    lc.diagnosisContext=validContext?{from_ts:fromTs,to_ts:toTs,requests,problems,anomaly,failed,stability}:null;
    // 即使目标渠道和日期与现页相同，也要刷新原因列表并渲染新的原范围指标。
    changed=true;
    if(lc.scope!=='err_anom'){lc.scope='err_anom'}
    if(lc.asc){lc.asc=false;changed=true}
    if(lc.timeDirty){lc.timeDirty=false;changed=true}
  }
  // 跨页带 user_id / username / token_name 进来时按各自字段筛；带 date 时切到那天。
  const userID=c.user_id?String(c.user_id):'';
  if(userID&&lc.filters.user_id!==userID){lc.filters.user_id=userID;changed=true}
  const username=(c.username||'').trim();
  if(username&&lc.filters.username!==username){lc.filters.username=username;changed=true}
  const tokenName=(c.token_name||'').trim();
  if(tokenName&&lc.filters.token_name!==tokenName){lc.filters.token_name=tokenName;changed=true}
  // 跨页可以只给 date（单日），也可以给 date + to_date（跨日范围）。
  // 只给 date 时结束日期必须跟随它，否则会沿用上一次的结束日期、把范围悄悄放大。
  if(c.date&&lc.date!==c.date){lc.date=c.date;changed=true}
  const toDate=(c.to_date||'').trim();
  if(c.date||toDate){
    const desiredEnd=toDate||c.date||rangeEnd();
    if(rangeEnd()!==desiredEnd){lc.toDate=desiredEnd;changed=true}
  }
  // 分钟范围必须成对接收；只有一半时不污染当前状态，后端也会 fail-closed。
  const fromTime=(c.from_time||'').trim(),toTime=(c.to_time||'').trim();
  if(fromTime&&toTime){
    if(lc.fromTime!==fromTime||lc.timeDirty){lc.fromTime=fromTime;changed=true}
    if(lc.toTime!==toTime){lc.toTime=toTime;changed=true}
    lc.timeDirty=false;
  }
  if(c.domain&&lc.filters.domain!==c.domain){lc.filters.domain=c.domain;changed=true}
  if(c.group&&lc.filters.group!==c.group){lc.filters.group=c.group;changed=true}
  if(c.channel_id&&lc.filters.channel_id!==String(c.channel_id)){lc.filters.channel_id=String(c.channel_id);changed=true}
  const tokenID=c.token_id?String(c.token_id):'';
  if(tokenID&&lc.filters.token_id!==tokenID){lc.filters.token_id=tokenID;changed=true}
  const endpoint=(c.endpoint||'').trim();
  if(endpoint&&lc.filters.endpoint!==endpoint){lc.filters.endpoint=endpoint;changed=true}
  const stream=String(c.stream||'').trim();
  if((stream==='true'||stream==='false')&&lc.filters.stream!==stream){lc.filters.stream=stream;changed=true}
  const requestID=(c.request_id||'').trim();
  if(requestID&&lc.filters.request_id!==requestID){lc.filters.request_id=requestID;changed=true}
  // 跨页进来时可指定范围，显式传才覆盖默认。
  if(c.scope&&SCOPES.includes(c.scope)&&lc.scope!==c.scope){lc.scope=c.scope;changed=true}
  else if(c.error_only!=null){ // 兼容旧链接
    // 旧链接的 error_only=false 曾意为"全部请求"，但本页已不提供该档；
    // 落到 err_anom（错误+异常）——它是最接近的语义，且仍是问题清单。
    const v=String(c.error_only)==='true'?'error':'err_anom';
    if(lc.scope!==v){lc.scope=v;changed=true}
  }
  if(changed)syncControls();
  return changed;
}

function clearDiagnosisContext(){lc.diagnosisContext=null;lc.meterReview=null}

// rangeEnd 已应用的结束日期。空值按单日处理，避免旧上下文缺字段时查出空集。
function rangeEnd(){return lc.toDate||lc.date}

function readTimeDraft(){
  return {
    fromDate:$('lcDate')?.value||'',toDate:$('lcToDate')?.value||'',
    fromTime:$('lcFromTime')?.value||'',toTime:$('lcToTime')?.value||''
  };
}

function validateTimeDraft(draft){
  const {fromDate,toDate,fromTime,toTime}=draft;
  if(!fromDate||!toDate)return '开始日期和结束日期必须同时填写。';
  if(!fromTime||!toTime)return '开始时间和结束时间必须同时填写。';
  const today=cstToday();
  if(fromDate>today||toDate>today)return '不能选择未来日期。';
  if(fromDate>toDate)return '开始日期不能晚于结束日期。';
  if(fromDate===toDate&&fromTime>toTime)return '同一天内开始时间不能晚于结束时间。';
  return '';
}

function applyTimeDraft(draft){
  lc.date=draft.fromDate;lc.toDate=draft.toDate;
  lc.fromTime=draft.fromTime;lc.toTime=draft.toTime;lc.timeDirty=false;
}

function syncTimeDraftUI(){
  const hint=$('lcTimeHint');
  if(hint){hint.hidden=!lc.timeDirty;hint.textContent=lc.timeDirty?'范围已修改，点查询生效':''}
  $('lcTimeRange')?.classList.toggle('pending',lc.timeDirty);
  // 草稿还没查询时，后移按钮也必须按输入框里的结束日期判断，不能沿用旧范围。
  const visibleEnd=lc.timeDirty?($('lcToDate')?.value||rangeEnd()):rangeEnd();
  const nextBtn=$('lcNextDay');
  if(nextBtn){const atToday=visibleEnd>=cstToday();nextBtn.disabled=atToday;nextBtn.title=atToday?'结束日期已是今天':'整段范围后移一天'}
}

// shiftRangeDraft 以输入框里的当前草稿为准整段平移；如果用户刚选了日期但未查询，
// 箭头也不能退回旧的已应用范围。成功平移后直接应用，保证输入框、摘要与查询一致。
function shiftRangeDraft(delta){
  const draft=readTimeDraft();
  const invalid=validateTimeDraft(draft);
  if(invalid){showError(invalid);return false}
  const fromDate=shiftDate(draft.fromDate,delta),toDate=shiftDate(draft.toDate,delta);
  if(toDate>cstToday())return false;
  applyTimeDraft({...draft,fromDate,toDate});
  return true;
}

function resetTimeRange(){
  const now=new Date();
  const end=cstMinute(now);
  const start=onDemandMinutes?cstMinute(new Date(now.getTime()-(onDemandMinutes-1)*60000)):end;
  applyTimeDraft({fromDate:start.date,toDate:end.date,fromTime:onDemandMinutes?start.time:'00:00',toTime:onDemandMinutes?end.time:'23:59'});
}

function queryAfterFilterChange(){
  if(!onDemandMinutes)return load();
  ++lc.generation;
  lc.abort?.abort();lc.abort=null;lc.loading=false;lc.hasMore=false;
  render();
  renderStatus('筛选条件已修改，点击查询后生效。');
}

function init(){
  lc.inited=true;
  resetTimeRange();
  initStandaloneInvestigation();

  $('lcPrevDay')?.addEventListener('click',()=>{
    clearDiagnosisContext();
    if(!shiftRangeDraft(-1))return;
    syncControls();queryAfterFilterChange();
  });
  $('lcNextDay')?.addEventListener('click',()=>{
    clearDiagnosisContext();
    if(!shiftRangeDraft(1))return; // 结束日期已到今天，不允许翻到未来
    syncControls();queryAfterFilterChange();
  });
  $('lcToday')?.addEventListener('click',()=>{
    clearDiagnosisContext();
    if(onDemandMinutes)resetTimeRange();else{lc.date=cstToday();lc.toDate=lc.date;lc.timeDirty=false}
    syncControls();queryAfterFilterChange();
  });
  // 日期与时间一律只记草稿：跨日范围要两个日期加两个时间同时确定，
  // 边改边查会发出中间态的错范围查询，还会占共享查询通道。
  const markTimeDirty=()=>{
    clearDiagnosisContext();
    const from=$('lcDate')?.value||'',to=$('lcToDate')?.value||'',
      fromTime=$('lcFromTime')?.value||'',toTime=$('lcToTime')?.value||'';
    lc.timeDirty=from!==lc.date||to!==rangeEnd()||fromTime!==lc.fromTime||toTime!==lc.toTime;
    syncTimeDraftUI();
  };
  $('lcDate')?.addEventListener('input',markTimeDirty);
  $('lcToDate')?.addEventListener('input',markTimeDirty);
  $('lcFromTime')?.addEventListener('input',markTimeDirty);
  $('lcToTime')?.addEventListener('input',markTimeDirty);

  document.querySelectorAll('[data-lc-scope]').forEach(btn=>btn.addEventListener('click',()=>{
    const v=btn.dataset.lcScope;
    if(lc.scope===v)return; // 点当前项不重复查库（该泳道与客户 Portal 共用）
    clearDiagnosisContext();lc.scope=v;
    syncControls();
    queryAfterFilterChange();
  }));

  // 排序：按钮组显式选方向，表头「时间」列点击切换。两处共用 setOrder，
  // 保证按钮高亮、表头箭头、实际查询三者永不脱节。
  document.querySelectorAll('[data-lc-order]').forEach(btn=>btn.addEventListener('click',()=>{
    setOrder(btn.dataset.lcOrder==='asc');
  }));
  const sortTh=$('lcSortTh');
  sortTh?.addEventListener('click',()=>setOrder(!lc.asc));
  sortTh?.addEventListener('keydown',e=>{
    // 表头是 role="button"，键盘可达性要跟上：回车/空格等同点击。
    if(e.key==='Enter'||e.key===' '){e.preventDefault();setOrder(!lc.asc)}
  });

  // 只有真正的 <select> 才绑 change（选完立即查）。
  // 文本框绝不能绑 change：它在失焦时触发，用户输入后点"查询"会先 blur 再 click，
  // 于是发两次相同查询。detail 泳道容量只有 1 且与客户 Portal 共用，
  // 白发一次就是让客户多排一次队。文本框统一走回车 / 查询按钮。
  ['lcGroup','lcDomain','lcChannel','lcStream'].forEach(id=>$(id)?.addEventListener('change',()=>{
    const key={lcGroup:'group',lcDomain:'domain',lcChannel:'channel_id',lcStream:'stream'}[id];
    clearDiagnosisContext();lc.filters[key]=$(id).value||'';
    // 选了具体渠道就不该再受域名约束（渠道更精确），避免两者冲突筛出空集。
    if(key==='channel_id'&&lc.filters.channel_id){lc.filters.domain='';syncControls()}
    queryAfterFilterChange();
  }));

  const applyText=()=>{
    const draft=readTimeDraft();
    const invalid=validateTimeDraft(draft);
    if(invalid){showError(invalid);return}
    const previousQuery=buildQuery(false);
    applyTimeDraft(draft);
    lc.filters.model=($('lcModel')?.value||'').trim();
    lc.filters.user_id=($('lcUserID')?.value||'').trim();
    lc.filters.username=($('lcUsername')?.value||'').trim();
    lc.filters.token_name=($('lcTokenName')?.value||'').trim();
    lc.filters.token_id=($('lcTokenID')?.value||'').trim();
    lc.filters.endpoint=($('lcEndpoint')?.value||'').trim();
    lc.filters.request_id=($('lcRequestID')?.value||'').trim();
    lc.filters.keyword=($('lcKeyword')?.value||'').trim();
    if(buildQuery(false)!==previousQuery)clearDiagnosisContext();
    lc.requiresManualQuery=false;
    syncControls();
    load();
    scheduleRefresh();
  };
  $('lcApply')?.addEventListener('click',applyText);
  ['lcModel','lcUserID','lcUsername','lcTokenName','lcTokenID','lcEndpoint','lcRequestID','lcKeyword'].forEach(id=>$(id)?.addEventListener('keydown',e=>{if(e.key==='Enter')applyText()}));

  $('lcReset')?.addEventListener('click',()=>{
    clearDiagnosisContext();
    lc.filters=emptyNavigationFilters();
    lc.scope='err_anom';lc.asc=false;resetTimeRange();
    syncControls();queryAfterFilterChange();
  });

  $('lcMore')?.addEventListener('click',()=>load(true));

  // 行展开：事件委托，避免每行绑监听。
  //
  // 按钮判断必须排在取行之前：复制/跳转按钮都在展开行(tr.lc-detail)里，
  // 而展开行没有 data-lc-id。先取行就会 closest 返回 null 直接 return，
  // 按钮永远点不动。
  $('lcTableBody')?.addEventListener('click',e=>{
    const copyBtn=e.target.closest('[data-lc-copy]');
    if(copyBtn){copyText(copyBtn.dataset.lcCopy);return}
    const cwBtn=e.target.closest('[data-lc-cw]');
    if(cwBtn){loadCloudWatchEvidence(cwBtn.dataset.lcCw);return}
    const cwCancel=e.target.closest('[data-lc-cw-cancel]');
    if(cwCancel){cancelCloudWatchInvestigation(cwCancel.dataset.lcCwCancel);return}
    const jumpBtn=e.target.closest('[data-lc-jump]');
    if(jumpBtn){window.monitorNavigate?.('channels',{domain:jumpBtn.dataset.lcJump});return}
    const tr=e.target.closest('tr[data-lc-id]');
    if(!tr)return; // 点在展开行的正文/空白上：不收起，便于选中复制文本
    const id=tr.dataset.lcId;
    if(lc.expanded.has(id))lc.expanded.delete(id);else lc.expanded.add(id);
    render();
  });

  const refreshIfVisible=()=>{
    refreshList();scheduleRefresh();
  };
  window.addEventListener('focus',refreshIfVisible);
  document.addEventListener('visibilitychange',()=>{
    if(document.hidden){if(lc.refreshTimer){clearTimeout(lc.refreshTimer);lc.refreshTimer=null}}
    else refreshIfVisible();
  });

  syncControls();
}

// 各筛选都展示后端的错误原因；原文和消费行计费摘要保留在详情。
function syncDetailHeader(){
  const th=$('lcDetailTh'), sub=$('lcDetailThSub');
  if(!th)return;
  th.textContent='错误原因';
  if(sub)sub.textContent='具体原因 · 展开查看依据、建议及错误原文';
}

// setOrder 切换时间排序方向。
// 必须重新从第一页取：游标是沿排序方向前进的，方向反了还沿用旧游标会翻到反方向、
// 吐出已经看过的行。load() 在 more 为假时会清空 rows 与游标，正好满足这一点。
function setOrder(asc){
  if(lc.asc===asc)return; // 点当前方向不重复查库（那条泳道与客户 Portal 共用）
  lc.asc=asc;
  syncControls();
  queryAfterFilterChange();
}

function syncControls(){
  // 用户改了范围但尚未点“查询”时保留全部草稿；其它自动查询仍沿用已应用范围。
  if(!lc.timeDirty){
    if($('lcDate'))$('lcDate').value=lc.date;
    if($('lcToDate'))$('lcToDate').value=rangeEnd();
    if($('lcFromTime'))$('lcFromTime').value=lc.fromTime;
    if($('lcToTime'))$('lcToTime').value=lc.toTime;
  }
  if($('lcDate'))$('lcDate').max=cstToday();
  if($('lcToDate'))$('lcToDate').max=cstToday();
  syncTimeDraftUI();
  document.querySelectorAll('[data-lc-scope]').forEach(btn=>{
    btn.classList.toggle('active',btn.dataset.lcScope===lc.scope);
  });
  if($('lcUserID'))$('lcUserID').value=lc.filters.user_id;
  if($('lcUsername'))$('lcUsername').value=lc.filters.username;
  if($('lcTokenName'))$('lcTokenName').value=lc.filters.token_name;
  if($('lcTokenID'))$('lcTokenID').value=lc.filters.token_id;
  if($('lcEndpoint'))$('lcEndpoint').value=lc.filters.endpoint;
  if($('lcStream'))$('lcStream').value=lc.filters.stream;
  if($('lcRequestID'))$('lcRequestID').value=lc.filters.request_id;
  if($('lcKeyword'))$('lcKeyword').value=lc.filters.keyword||'';
  ['lcGroup','lcDomain','lcChannel','lcModel'].forEach(id=>{
    const key={lcGroup:'group',lcDomain:'domain',lcChannel:'channel_id',lcModel:'model'}[id];
    if($(id))$(id).value=lc.filters[key]||'';
  });
  // 标签显示已应用范围本身，跨日时必须两端都写出来，避免看成单日。
  const label=$('lcDateLabel');
  if(label){
    const end=rangeEnd();
    const single=lc.date===end;
    label.textContent=single
      ?(lc.date===cstToday()?`今天 ${lc.fromTime}–${lc.toTime}`:`${lc.date} ${lc.fromTime}–${lc.toTime}`)
      :`${lc.date} ${lc.fromTime} → ${end} ${lc.toTime}`;
  }
  syncDetailHeader();
  // 排序三处显示保持一致：按钮组高亮、表头箭头、表头副说明。
  document.querySelectorAll('[data-lc-order]').forEach(btn=>{
    btn.classList.toggle('active',(btn.dataset.lcOrder==='asc')===lc.asc);
  });
  const arrow=$('lcSortArrow');
  if(arrow)arrow.textContent=lc.asc?'↑':'↓';
  const hint=$('lcSortHint');
  if(hint)hint.textContent=lc.asc?'最早在上':'最新在上';
  const sortTh=$('lcSortTh');
  if(sortTh)sortTh.setAttribute('aria-label',lc.asc?'时间正序，点击改为倒序':'时间倒序，点击改为正序');
}

// ═══════════ 取数 ═══════════

async function loadFilterOptions(){
  // 渠道会新增、改名或删除，永久缓存会让排障筛选一直停在旧快照。
  // 一分钟 TTL 足以避免频繁请求；每次重新进入本页都会检查是否需要刷新。
  if(lc.opts&&Date.now()-lc.optsLoadedAt<60000)return;
  if(lc.optsLoading)return;
  lc.optsLoading=true;
  try{
    // cache:'no-store' 与后端的 Cache-Control: private, no-store 配套（RB-03）：
    // 响应含渠道名/ID 与上游主域名，不得留在浏览器缓存里被后续会话读到。
    const r=await fetch('/logchain/filters',{cache:'no-store',headers:{'Accept':'application/json'}});
    if(r.status===401){location.href='/login';return}
    if(!r.ok)return; // 下拉取不到不阻塞主表，用户仍可用文本框筛
    lc.opts=await r.json();lc.optsLoadedAt=Date.now();
    populateFilters();
  }catch(e){/* 同上，静默降级；保留上一次可用选项 */}
  finally{lc.optsLoading=false}
}

function populateFilters(){
  const o=lc.opts;if(!o)return;
  setOptions('lcGroup',(o.groups||[]).map(g=>({v:g,t:g})),lc.filters.group,'全部服务分组');
  setOptions('lcDomain',(o.domains||[]).map(d=>({v:d,t:d})),lc.filters.domain,'全部上游主域名');
  setOptions('lcChannel',(o.channels||[]).map(c=>({
    v:String(c.id),
    t:`${c.name||('#'+c.id)}${c.domain?' · '+c.domain:''}${c.deleted?' (已删除)':''}`
  })),lc.filters.channel_id,'全部渠道');
}

function setOptions(id,items,current,placeholder){
  const el=$(id);if(!el)return;
  el.innerHTML=`<option value="">${esc(placeholder)}</option>`+
    items.map(i=>`<option value="${esc(i.v)}">${esc(i.t)}</option>`).join('');
  el.value=current||'';
}

function buildQuery(more){
  const q=new URLSearchParams();
  if(lc.meterReview){q.set('meter_log_id',lc.meterReview.id);q.set('meter_epoch',lc.meterReview.epoch)}
  // 单日：from=to=当天；分钟范围结束值也包含整分钟，由后端转成下一分钟排他上界。
  q.set('from',lc.date);q.set('to',rangeEnd());
  q.set('from_time',lc.fromTime);q.set('to_time',lc.toTime);
  // 查看范围 → 后端参数。error_only 与 anomaly 互斥（后端会拒），只能设其一。
  // err_anom 也走后端（anomaly=err_anom），不在前端滤：
  // 前端过滤会让 limit/has_more/计数三者失准。
  if(lc.scope==='error')q.set('error_only','true');
  else if(lc.scope==='stream')q.set('anomaly','stream');
  else if(lc.scope==='response_failed')q.set('anomaly','response_failed');
  else if(lc.scope==='response_incomplete')q.set('anomaly','response_incomplete');
  else if(lc.scope==='refusal')q.set('anomaly','refusal');
  else if(lc.scope==='client_gone')q.set('anomaly','client_gone');
  else if(lc.scope==='billing')q.set('anomaly','billing');
  else if(lc.scope==='anomaly_all')q.set('anomaly','all');
  else if(lc.scope==='err_anom')q.set('anomaly','err_anom');
  if(lc.filters.group)q.set('group',lc.filters.group);
  if(lc.filters.domain)q.set('domain',lc.filters.domain);
  if(lc.filters.channel_id)q.set('channel_id',lc.filters.channel_id);
  if(lc.filters.model)q.set('model',lc.filters.model);
  if(lc.filters.user_id)q.set('user_id',lc.filters.user_id);
  if(lc.filters.username)q.set('username',lc.filters.username);
  if(lc.filters.token_name)q.set('token_name',lc.filters.token_name);
  if(lc.filters.token_id)q.set('token_id',lc.filters.token_id);
  if(lc.filters.endpoint)q.set('endpoint',lc.filters.endpoint);
  if(lc.filters.stream)q.set('stream',lc.filters.stream);
  if(lc.filters.request_id)q.set('request_id',lc.filters.request_id);
  if(lc.filters.keyword)q.set('keyword',lc.filters.keyword);
  if(lc.asc)q.set('order','asc'); // 后端只认 "asc"，缺省即倒序
  q.set('limit','100');
  // 游标必须成对传：排序键是 (created_at, id)，只给 id 定位不到续查位置，
  // 后端会显式拒绝（避免"加载更多"从头再来、出现重复行）。
  if(more&&lc.nextBeforeTs&&lc.nextBeforeID){
    q.set('before_ts',String(lc.nextBeforeTs));
    q.set('before_id',String(lc.nextBeforeID));
  }
  return q.toString();
}

// load 取一页数据。
//
// 不能用 "if(lc.loading)return" 拦所有请求：那样在请求进行中改筛选条件会被静默丢弃，
// 表格停在旧结果上，用户以为筛选没生效。这里只拦重复分页；新的首屏查询仍会递增
// 世代并中止旧请求。这样既允许筛选抢占旧请求，又避免双击“加载更多”重复占共享泳道。
async function load(more,automatic=false){
  if(lc.requiresManualQuery)return;
  if(!more&&!automatic&&[...lc.cwState].some(([id,s])=>id!==STANDALONE_INVESTIGATION&&s.loading)){
    if(lc.querySnapshot){Object.assign(lc,lc.querySnapshot,{filters:{...lc.querySnapshot.filters}});syncControls()}
    showError('行内排障任务仍在执行，请先完成或取消该任务，再切换筛选或重新查询。');return;
  }
  if(more&&(lc.loading||!lc.hasMore||!lc.nextBeforeTs||!lc.nextBeforeID))return;
  const query=buildQuery(more);
  const sameQuery=!more&&query===lc.displayedQuery;
  if(!more&&(!automatic||!lc.querySnapshot))lc.querySnapshot=querySnapshot();
  const gen=++lc.generation;
  lc.loading=true;
  lc.abort?.abort();
  const ac=new AbortController();lc.abort=ac;
  if(!more&&!sameQuery){
    lc.rows=[];lc.expanded.clear();
    clearRowInvestigationStates();lc.displayedQuery='';
    lc.paged=false;
    // Do not leave the previous snapshot's timestamp/watermark visible while
    // a new query is in flight or after it fails.
    lc.generatedAt=0;lc.throughTs=0;lc.lagSeconds=0;lc.targetTs=0;lc.requestedThroughTs=0;lc.coverageComplete=null;lc.coverageStatus='';lc.coverageNote='';
    // 新筛选一开始就废弃旧页的分页能力。否则旧按钮在新响应回来前仍可点击，
    // 会中止新筛选并拿旧游标发一次 append 查询。
    lc.hasMore=false;lc.nextBeforeTs=0;lc.nextBeforeID=0;
  }
  // 状态必须在 fetch 前同步反映到 DOM：事件处理器返回前封住第二次点击。
  const moreBtn=$('lcMore');
  if(moreBtn){moreBtn.disabled=true;if(!more)moreBtn.hidden=true}
  renderStatus(more?'加载更多…':'加载中…');
  try{
    // 同上（RB-03）。这个接口的敏感度更高：含客户标识、令牌名与上游错误原文。
    const r=await fetch('/logchain/requests?'+query,{cache:'no-store',signal:ac.signal,headers:{'Accept':'application/json'}});
    if(gen!==lc.generation)return;
    if(r.status===401){location.href='/login';return}
    const text=await r.text();
    if(gen!==lc.generation)return; // 已被更新的请求取代,丢弃本次结果
    let data={};
    try{data=JSON.parse(text)}catch(e){throw new Error(`响应不是 JSON（HTTP ${r.status}）：${text.slice(0,200)}`)}
    // 同名客户：后端不猜，交出候选让人选。这里必须给出可点选项，
    // 否则用户只看到一句“请选择具体客户”却无从下手。
    if(!r.ok&&data.username_ambiguous&&Array.isArray(data.candidates)&&data.candidates.length){
      lc.displayedQuery='';lc.expanded.clear();clearRowInvestigationStates();
      lc.rows=[];lc.hasMore=false;lc.nextBeforeTs=0;lc.nextBeforeID=0;lc.radius=null;lc.radiusStale=false;
      showUsernameChoices(data.username||lc.filters.username,data.candidates,data.error||'');
      return;
    }
    if(!r.ok)throw new Error(data.error||`HTTP ${r.status}`);
    clearError();
    const rows=data.rows||[];
    if(sameQuery)retainVisibleRowState(rows);
    lc.paged=!!more;
    if(!more)lc.displayedQuery=query;
    lc.rows=more?lc.rows.concat(rows):rows;
    lc.hasMore=!!data.has_more;
    lc.nextBeforeTs=+data.next_before_ts||0;
    lc.nextBeforeID=+data.next_before_id||0;
    lc.blindSpots=data.blind_spots||[];
    // more=true 即「加载更早的记录」：本次 radius 只覆盖新取的这一页，
    // 而表格显示的是累积行，故标记为失效而不是用它覆盖。
    if(more){lc.radiusStale=true}
    else{lc.radius=data.blast_radius||null;lc.radiusStale=false}
    lc.scopeEcho=data.scope||null;
    lc.note=data.note||'';
    lc.enrichError=data.channel_enrich_error||'';
    lc.edgeEvidenceError=data.edge_evidence_error||'';
    lc.cloudWatchEnabled=!!data.cloudwatch_enabled;
    lc.correlationError=data.upstream_correlation_error||'';
    // 后端统计只覆盖本次返回页；加载更多后 rows 会累积，不能把新页分母
    // 冒充成整张表，故累积模式下隐藏这项统计，单页时才展示。
    lc.attribution=more?null:(data.attribution||null);
    lc.evidenceMode=data.nginx_evidence_mode||'off';
    lc.evidenceVerified=!!data.nginx_evidence_verified;
    lc.evidenceCoverage=data.nginx_evidence_coverage||null;
    lc.generatedAt=+data.generated_at||0;
    lc.throughTs=+data.query_through_ts||+data.through_ts||0;
    lc.lagSeconds=+data.lag_seconds||0;
    lc.targetTs=+data.target_ts||0;
    lc.requestedThroughTs=+data.requested_to_ts||0;
    lc.coverageComplete=data.coverage_complete===true;
    lc.coverageStatus=String(data.coverage_status||'');
    lc.coverageNote=String(data.coverage_note||'');
    // 必须由 finally 在 render() 之前解锁：render() 里 moreBtn.disabled=lc.loading，
    // 顺序反了会让按钮永久停在 disabled。
  }catch(e){
    if(e.name==='AbortError'||gen!==lc.generation)return;
    showError(e.message||String(e));
  }finally{
    // 只有最新世代能解锁和重绘。旧请求被新筛选或离页动作中止后，不能提前
    // 放开 loading，也不能用旧状态覆盖当前页面。成功和失败都统一只重绘一次。
    if(gen===lc.generation){
      if(lc.abort===ac)lc.abort=null;
      lc.loading=false;
      render();
    }
  }
}

// showError 查询失败。
//
// 必须与“查到 0 条”明确区分：失败意味着**这次没查成，不知道有没有问题**，
// 而空结果意味着查成了但没匹配。两者混同会让人把一次超时当成"这段时间很正常"。
function showError(msg){
  return updateView(()=>renderError(msg));
}
function renderError(msg){
  const el=$('lcError');
  if(!el)return;
  const text=String(msg||'');
  // 超时/预算类失败给出可操作建议：缩小范围比反复重试更有效。
  const timeoutLike=/超时|timeout|MAX_EXECUTION_TIME|deadline/i.test(text);
  const advice=timeoutLike
    ? '<div class="lc-sub" style="margin-top:4px">这次查询没有完成，因此<b>无法判断这段时间有没有问题</b>。请缩小时间范围，或加上客户、渠道、Request ID 等条件后重试。</div>'
    : '<div class="lc-sub" style="margin-top:4px">这次查询没有完成，结果不可用；这不等于该范围内没有问题。</div>';
  el.hidden=false;
  el.innerHTML=`<b>查询失败</b><div style="margin-top:4px">${esc(text)}</div>`+advice;
}

// showUsernameChoices 同名客户的选择入口。
//
// 不自动选第一个，也不并成一份结果：多个客户的请求混在一起时，页面看起来像
// “这一个客户的问题”，据此得出的结论会落到错的客户身上。选中后按客户 ID 精确查，
// 客户名同时保留以便看出当初是按哪个名字找到的。
function showUsernameChoices(username,candidates,reason){
  const el=$('lcError');
  if(!el)return;
  el.hidden=false;
  el.innerHTML=`<b>客户名「${esc(username)}」对应多个客户</b>`+
    `<div style="margin-top:4px">${esc(reason||'请选择具体客户后再查询。')}</div>`+
    `<div class="lc-username-choices" style="margin-top:6px;display:flex;gap:6px;flex-wrap:wrap">`+
    candidates.map(x=>`<button type="button" data-lc-pick-user="${esc(x.user_id)}">`+
      `#${esc(x.user_id)} ${esc(x.username||username)}${x.group?' · '+esc(x.group):''}</button>`).join('')+
    `</div>`;
  el.querySelectorAll('[data-lc-pick-user]').forEach(btn=>btn.addEventListener('click',()=>{
    clearDiagnosisContext();
    lc.filters.user_id=btn.dataset.lcPickUser;
    lc.filters.username=username;
    syncControls();
    load();
  }));
}
function clearError(){updateView(()=>{const el=$('lcError');if(el)el.hidden=true})}

async function copyText(t){
  try{await navigator.clipboard.writeText(t);toast('已复制')}
  catch(e){toast('复制失败，请手动选择文本')}
}
function toast(msg){
  const el=$('lcToast');if(!el)return;
  el.textContent=msg;el.hidden=false;
  clearTimeout(el._t);el._t=setTimeout(()=>{el.hidden=true},1600);
}

// ═══════════ 渲染 ═══════════

function renderStatus(text){
  return updateView(()=>renderStatusContent(text));
}
function renderStatusContent(text){
  const el=$('lcStatus');
  if(!el)return;
  if(text){el.textContent=text;return}
  if(!lc.generatedAt){el.textContent=onDemandMinutes?`纯按需模式。点击查询读取日志，列表最多 ${onDemandMinutes} 分钟。`:'';return}
  const generated=fullTime(lc.generatedAt),through=fullTime(lc.throughTs);
  const status=lc.coverageComplete===false?' · '+(lc.coverageStatus==='collecting'?'正在采集':'数据可能不完整'):'';
  const pause=refreshPauseReason();
  el.textContent='已更新 '+generated+' · 查询水位 '+through+(lc.lagSeconds>0?' · 延迟 '+dur(lc.lagSeconds):'')+status+(pause?' · '+pause:'');
}

// upstreamCell 渠道 → 上游主域名。三种状态语义完全不同，必须区分显示：
//   正常          渠道名 → 域名
//   快照缺失      渠道 #id（渠道快照缺失）—— 不是"没有上游"
//   channel_id=0  未打到渠道 —— 请求在选渠道前就失败了
function upstreamCell(r){
  if(!r.channel_id){
    return `<span class="badge badge-muted" title="请求在选定渠道前就失败了（如限流、无可用渠道、分组无权限）">未打到渠道</span>`;
  }
  const chan=esc(r.channel_name||('#'+r.channel_id));
  const flags=[];
  if(r.channel_deleted)flags.push('<span class="gtag" title="该渠道已从 NewAPI 删除，快照保留以便查历史">已删除</span>');
  if(r.channel_status===2)flags.push('<span class="gtag" title="手动禁用">已禁用</span>');
  if(r.channel_status===3)flags.push('<span class="gtag" title="自动禁用（熔断）">自动禁用</span>');
  if(r.channel_unresolved){
    return `<div><span title="渠道 ID ${esc(r.channel_id)}">${chan}</span></div>`+
      `<div class="lc-sub" title="本地渠道快照里查不到这个渠道，因此无法得知它的上游主域名。不等于该请求没有上游。">⚠ 渠道快照缺失</div>`;
  }
  const actual=r.diagnostic_facts?.fields?.actual_upstream_host;
  const dom=actual?.scope==='request'
    ? `<b class="lc-domain" title="请求发生时记录的实际上游主机">${esc(actual.value)}</b>`
    : r.upstream_domain
    ? `<b class="lc-domain" title="当前渠道快照，不能代表历史实际转发地址">${esc(r.upstream_domain)}</b><span class="lc-sub">（当前快照）</span>`
    : `<span class="lc-sub">（无主域名）</span>`;
  return `<div>${chan} ${flags.join(' ')}</div><div class="lc-arrow">→ ${dom}</div>`;
}

function modelCell(r){
  let html=`<span>${esc(r.model_name||'—')}</span>`;
  // 模型映射：客户请求的名字与上游实际收到的不同，排障时必须让人看见。
  if(r.is_model_mapped&&r.upstream_model_name){
    html+=`<div class="lc-sub" title="发生模型映射：上游实际收到的模型名">↳ ${esc(r.upstream_model_name)}</div>`;
  }
  return html;
}

// contentCell 错误原文。限高显示，点行展开看全文；原文一字不改。
// contentCell 明细列主内容。按行的性质决定显示什么，不按当前筛选——
// "错误+异常"混排时同一列里两种行并存，各自显示对自己有意义的东西。
//
// 错误行(type=5)：content 是上游返回的错误原文，直接显示。
// 异常行(type=2 且有标签)：多数 content 是计费摘要；“未交付·未扣费”例外，
//   其 content 是 new-api 写下的异常事实，应直接展示。其它异常的真正诊断信息仍是
//   end_reason / end_error，计费摘要退到展开区（核对计价时才有用）。
// faultCell 疑似责任方。
//
// ★ 这一列是**推断**，与其它列性质不同 ★
// 其余列都在转述 new-api / 上游写下的事实；这一列是我方规则对事实的解读。
// 因此三件事必须同时做到，缺一件就会让人把推断当结论：
//   1. 依据（fault_why）必须可见 —— 放在 title 里，悬停即见
//   2. 可信度必须显式标出 —— low 的加「?」并降低视觉权重
//   3. 「待判」必须如实显示，不能为了好看凑一个答案
//
// 判错的代价不是"少看到信息"，而是**找错人**：判成我方会让人去改自己的配置，
// 而问题其实在上游（这个错我在评估阶段真犯过，连错三次）。
const FAULT_LABEL={
  upstream:{t:'上游',c:'lc-fault-up'},
  ours:{t:'我方',c:'lc-fault-ours'},
  downstream:{t:'下游',c:'lc-fault-down'},
  unknown:{t:'待判',c:'lc-fault-unknown'}
};
const FAULT_CLASS_LABEL={
  upstream_5xx:'上游 5xx',transport_timeout:'传输超时',rate_limit_capacity:'限流或容量',
  auth_quota_account:'账号额度',route_no_channel:'无可用渠道',client_gone:'连接断开',
  telemetry_gap:'采集证据缺口',unknown:'待判'
};
const EVIDENCE_LEVEL_LABEL={exact:'同次尝试精确证据',correlated:'关联证据',inferred:'规则推断',unavailable:'证据不足'};
const RESPONSIBILITY_LABEL={upstream:'上游',platform:'平台',client:'客户端',user_config:'客户配置或额度',unknown:'无法分类',insufficient_evidence:'证据不足，责任待判'};

// 上游关联的置信度标签。
//
// ★ 四档的措辞与配色必须让人一眼分出「证据」和「推断」★
// exact 是同一请求的铁证（双方错误原文里嵌着同一个模型商 request id）；
// probable 只是时间窗内唯一，可能认错。把后者当前者用，会照着别的请求的
// 上游日志去解释眼前的故障——比没有关联更糟。
// 所以 exact 用绿（放心用），probable 用黄（留个心眼），ambiguous 用灰（别用）。
const CORRELATE_LABEL={
  exact:{t:'精确匹配',cls:'lc-corr-exact',
    tip:'铁证：双方错误原文里嵌着同一个模型商 request id，是同一次请求的两侧视角'},
  probable:{t:'高置信推断',cls:'lc-corr-probable',
    tip:'推断，非铁证：按模型名 + 状态码 + 时间窗匹配且窗内唯一。实测 10 秒窗内约 82% 唯一，即约两成可能认错'},
  // not_applicable 与 none 必须分开显示。
  // none 会让人去查采集是不是漏了；而这一档是上游自身没有记录，那趟核对必然白跑。
  // 实测依据：我方 08-26 23:52 那条 524，上游 507 条日志里 524 一条都没有——
  // 524 由 Cloudflare 在上游应用之前就返回了，上游从未看到这次请求。
  not_applicable:{t:'上游无此记录（非采集缺失）',cls:'lc-corr-na',
    tip:'该错误由上游前置 CDN 产生，请求未到达上游应用，上游自身不会有对应日志。不必去查采集'},
  none:{t:'未找到对应',cls:'lc-corr-none',
    tip:'该请求时刻已经处于连续采集覆盖区间，但上游日志里没有相近时刻的同模型同状态码错误'},
  not_selected:{t:'该上游未开启采集',cls:'lc-corr-incomplete',
    tip:'该域名未进入上游错误日志采集白名单。这里表示没有证据，不代表上游没有异常'},
  not_collected:{t:'尚无有效采集覆盖',cls:'lc-corr-incomplete',
    tip:'该上游尚未完成一次连续采集。这里表示没有证据，不代表上游没有异常'},
  incomplete:{t:'采集范围未覆盖',cls:'lc-corr-incomplete',
    tip:'采集当前异常，或请求时刻不在已经连续核验的区间内。这里表示没有证据，不代表上游没有异常'},
  ambiguous:{t:'无法唯一对应',cls:'lc-corr-ambiguous',
    tip:'上游在相近时刻有多条同模型同状态码的错误。宁可不给结论也不给错结论，故只报候选条数'}
};
function faultCell(r){
  if(r.diagnosis){
    const d=r.diagnosis, cls=FAULT_LABEL[r.fault]?.c||'lc-fault-unknown';
    const verdict=rowDiagnosticDisplay(r),sharedClass=verdict.classLabel;
    const evidence=verdict.level||'';
    const code=r.fault_evidence?.responsibility||d.responsibility_code;
    const responsibility=RESPONSIBILITY_LABEL[code]||code||verdict.responsibility||'责任方待查';
    const sharedLine=sharedClass||evidence?`<div class="lc-sub">${esc(sharedClass||'统一判定')} · ${esc(evidence||'证据不足')} · ${esc(responsibility)}</div>`:'';
    const tip=[d.basis,...verdict.missing.map(([label,value])=>label+'：'+value)].filter(Boolean).join('\n');
    return `<span class="lc-fault-tag ${cls}" title="${esc(tip)}">${esc(verdict.responsibility||'责任方待查')}</span>`+
      `<div class="lc-sub">${verdict.state||'原因状态未记录'}${d.responsibility==='待查'?' · 责任方待查':''}</div>${sharedLine}`;
  }
  const shared=r.fault_evidence;
  if(shared&&shared.fault_class){
    const cls=FAULT_LABEL[r.fault]?.c||'lc-fault-unknown';
    const label=FAULT_CLASS_LABEL[shared.fault_class]||shared.fault_class;
    const evidence=EVIDENCE_LEVEL_LABEL[shared.evidence_level]||shared.evidence_level||'证据不足';
    const responsibility=RESPONSIBILITY_LABEL[shared.responsibility]||shared.responsibility||'证据不足，责任待判';
    const tip=[rowFaultReason(r),shared.basis,`证据：${evidence}`,shared.missing?.length?`待补：${shared.missing.join('、')}`:''].filter(Boolean).join('\n');
    return `<span class="lc-fault-tag ${cls}" title="${esc(tip)}">${esc(label)}</span>`+
      `<div class="lc-sub">${esc(responsibility)} · ${esc(evidence)}</div>`;
  }
  if(!r.fault)return '<span class="lc-sub">—</span>';
  const m=FAULT_LABEL[r.fault];
  // 后端将来新增取值时按原值显示，不吞掉——归因最怕"没见过的情况被藏起来"。
  const label=m?m.t:r.fault;
  const cls=m?m.c:'lc-fault-unknown';
  const why=r.fault_why||'';
  const conf=r.fault_confidence||'';
  // 低可信度加问号并置灰：403/413 这类样本不足的映射不能与 502/503 同等呈现。
  const mark=conf==='low'?'<span class="lc-fault-q" title="可信度低：样本不足或判据本身模糊">?</span>':'';
  const dim=conf==='low'?' lc-fault-dim':'';
  const confText={high:'可信度高',mid:'可信度中',low:'可信度低（样本不足）',none:''}[conf]||'';
  const tip=[why,confText].filter(Boolean).join('\n');
  // 有上游关联时加个小圆点：不展开也能看出这行有上游侧证据可查。
  // 只对 exact / probable 加——ambiguous 没有可看的内容，加了是空跑一趟。
  // 挂在责任方这一列而不是单开一列：上游日志正是复核归因结论的材料，
  // 而表格宽度已经很紧，单开一列要挤掉别的。
  const um=r.upstream_match;
  let dot='';
  if(um&&(um.confidence==='exact'||um.confidence==='probable')){
    const dt=um.confidence==='exact'
      ? {c:'lc-corr-dot-exact',t:'有上游侧日志可对照（精确匹配，铁证）'}
      : {c:'lc-corr-dot-probable',t:'有上游侧日志可对照（高置信推断，约两成可能认错）'};
    dot=`<span class="lc-corr-dot ${dt.c}" title="${esc(dt.t)}"></span>`;
  }
  const reason=r.fault_reason||'';
  return `<span class="lc-fault-tag ${cls}${dim}" title="${esc(tip)}">${esc(label)}${mark}</span>${dot}`+
    (reason?`<div class="lc-sub lc-fault-reason">${esc(reason)}</div>`:'');
}

function rowFaultReason(r,d=r.diagnosis,reason=d?.reason||r.fault_evidence?.reason||r.fault_reason){
  // The legacy 429 reason alone does not identify which account was limited.
  const shared=r.fault_evidence||{};
  const facts=r.diagnostic_facts?.fields||{};
  const errorCode=String(d?.error_code||shared.error_code||facts.error_code?.value||facts.upstream_error_code?.value||r.upstream_error_code||'').trim().toLowerCase();
  const responsibility=String(shared.responsibility||d?.responsibility_code||d?.responsibility||r.fault||'').trim().toLowerCase();
  // 402 is a shared status for two different account facts. Preserve the
  // source code and the account owner in the wording instead of reusing the
  // old generic "upstream balance" text from saved projections.
  if((shared.fault_class||d?.fault_class)==='auth_quota_account' &&
    (errorCode==='insufficient_user_quota'||errorCode==='account_quota_exceeded')){
    const platform=responsibility==='platform'||responsibility==='ours'||responsibility==='fault_ours';
    if(platform)return errorCode==='insufficient_user_quota'?'上游报告我方账号额度不足':'上游报告我方账号额度超限';
    if(responsibility==='upstream'||responsibility==='upstream_relay'||responsibility==='model_provider'){
      return errorCode==='account_quota_exceeded'?'上游账号额度超限':reason;
    }
  }
  if((shared.fault_class||d?.fault_class)!=='rate_limit_capacity'||(shared.responsibility||d?.responsibility_code)!=='platform')return reason;
  if((shared.evidence_level||d?.evidence_level)!=='exact'||d?.cause_known===false||shared.conflict||d?.conflict)return reason;
  if(reason==='上游并发／限流限制'||reason==='上游限流')return '平台限流';
  if((shared.variant||d?.variant)==='rate_limit'&&!reason)return '平台限流';
  return reason;
}

function contentCell(r){
  const reason=rowFaultReason(r);
  if(reason)return `<div class="lc-content">${esc(reason)}</div>`;
  const isAnom=(r.anomaly_tags||[]).length>0;
  if(r.type===2&&isAnom){
    const tags=r.anomaly_tags;
    const protocol=tags.find(t=>['response_failed','response_incomplete','refusal','incomplete_output_limit'].includes(t));
    if(protocol)return `<div class="lc-content">${esc(anomalyTagLabel(r,protocol))}</div>`;
    const er=r.end_reason||'';
    const ee=r.end_error||'';
    if(er&&er!=='eof'){
      // 流中断：结束原因是主信息，中断原文补充说明。
      return `<div class="lc-content">${esc(er)}${ee?' · '+esc(ee):''}</div>`;
    }
    if(er==='eof'&&r.stream_error_count>0){
      return `<div class="lc-content">流内出错 ${nfmt(r.stream_error_count)} 次，连接结束原因为 EOF</div>`;
    }
    return `<div class="lc-content">${esc(tags.map(t=>anomalyTagLabel(r,t)).join(' + '))}</div>`;
  }
  const c=r.content||'';
  if(!c)return `<span class="lc-sub">（无内容）</span>`;
  return `<div class="lc-content">${esc(c)}</div>`;
}

// anomalyTagsHTML 把后端给的 anomaly_tags 渲染成标签。
// 标签由后端判定，前端不自己算——两处各判一次一旦口径不一致，
// 会出现"筛出来了但没标签"这种自相矛盾的结果。
const TAG_LABEL={
  client_gone:{t:'等待后连接断开（日志零输出）',c:'lc-tag-gone'},
  stream:{t:'流未正常结束',c:'lc-tag-stream'},
  response_failed:{t:'流内失败',c:'lc-tag-stream'},
  protocol_failed:{t:'流内失败',c:'lc-tag-stream'},
  response_incomplete:{t:'响应未完成',c:'lc-tag-stream'},
  protocol_incomplete:{t:'响应未完成',c:'lc-tag-stream'},
  refusal:{t:'模型拒绝',c:'lc-tag-stream'},
  model_refusal:{t:'模型拒绝',c:'lc-tag-stream'},
  incomplete_output_limit:{t:'正常输出上限',c:'lc-tag-free'},
  billing_unpaid:{t:'日志零输出 · 有计费记录（待核对）',c:'lc-tag-unpaid'},
  undelivered_unbilled:{t:'日志零输出 · 无计费记录',c:'lc-tag-unbilled'},
  billing_free:{t:'日志有输出 · 未记录扣费',c:'lc-tag-free'}
};
function anomalyTagLabel(r,t){
  if(t==='client_gone'&&(r.use_time_known===false||!(r.use_time>3)||r.completion_tokens!==0))return '连接断开';
  return TAG_LABEL[t]?.t||t;
}
function anomalyTagsHTML(r){
  const tags=r.anomaly_tags||[];
  if(!tags.length)return '';
  return tags.map(t=>{
    const m=TAG_LABEL[t];
    // 后端将来新增标签时按原值显示，不吞掉——排障最怕没见过的情况被藏起来。
    const label=anomalyTagLabel(r,t);
    return m?`<span class="lc-tag ${m.c}">${esc(label)}</span>`
            :`<span class="lc-tag lc-tag-stream">${esc(t)}</span>`;
  }).join('');
}

function recordedDuration(r){
  if(r.use_time_known===false||!Number.isFinite(r.use_time)||r.use_time<0)return '未记录';
  return r.use_time===0?'0s':dur(r.use_time);
}
function recordedOutput(r){
  return Number.isSafeInteger(r.completion_tokens)&&r.completion_tokens>=0?nfmt(r.completion_tokens):'未记录';
}
function endReasonHTML(r){
  const p=protocolFacts(r);
  if(!p.streamEndReason&&!p.failureStage&&!p.transportError&&!p.cancelSource&&!p.terminalEvent&&!p.responseStatus)return '';
  const observed=[['总耗时',recordedDuration(r)],['输出 tokens',recordedOutput(r)],['连接结束',p.streamEndReason],
    ['协议结果',p.responseStatus||'未记录'],['终止事件',p.terminalEvent],['失败阶段',p.failureStage],
    ['传输错误',p.transportError],['取消来源',p.cancelSource||(p.streamEndReason==='client_gone'?'未记录':'')]];
  return `<div class="lc-endreason">${observed.filter(([,value])=>value).map(([label,value])=>label+'：'+esc(value)).join(' · ')}</div>`;
}

// ═══════════ 请求视图 ═══════════
//
// 一个用户请求可能落多条日志：换渠道重试各写一条 type=5，最终还可能写一条
// type=2 消费日志。按日志条数看会把“1 个请求失败 3 次”读成“3 个请求出问题”，
// 影响面被放大。
//
// ★ 只按 Request ID 归并 ★
// 没有 Request ID 时绝不按时间/客户/模型猜同一请求——猜错会把不同客户的
// 请求并成一条，比不合并更糟。这类记录各自独立成组并标注无法关联。
//
// ★ 折叠的是归属，不是原因 ★
// 同一请求的多次尝试原因常常不同（429 → 503 → 524）。组内每条记录仍独立成行、
// 保留各自渠道与原文；摘要只说“可见尝试 + 可见日志最后状态”，不把多个原因合成一个。
function groupRequests(rows){
  const groups=[];
  const byID=new Map();
  rows.forEach(r=>{
    const rid=(r.request_id||'').trim();
    if(!rid){
      groups.push({key:'noid:'+r.id,requestID:'',rows:[r],unlinkable:true});
      return;
    }
    let g=byID.get(rid);
    if(!g){g={key:'rid:'+rid,requestID:rid,rows:[],unlinkable:false};byID.set(rid,g);groups.push(g)}
    g.rows.push(r);
  });
  return groups;
}

// Only count explicitly identified attempts within this request. Two retries
// on the same channel can occur in one second.
function requestAttempts(g){
  const ids=new Set();
  let unbound=0;
  for(const r of g.rows){
    const attempt=r.diagnostic_facts?.fields?.attempt_id?.value;
    if(!g.unlinkable&&r.request_id&&attempt&&!r.protocol_facts?.conflict&&!r.diagnostic_conflict&&!r.fault_evidence?.conflict)ids.add(attempt);
    else unbound++;
  }
  return {count:ids.size,unbound};
}

// Keep retry evidence separate from the root Request ID. A failed channel
// must remain visible when a later channel succeeds for the same request.
function requestAttemptEvidence(g){
  const out=[],seen=new Set();
  const add=(r,channel,attempt,retry,status,host,state,upstreamID,tone)=>{
    channel=String(channel||'').trim(); attempt=String(attempt||'').trim(); retry=String(retry||'').trim();
    status=Number(status)||0; host=String(host||'').trim(); upstreamID=String(upstreamID||'').trim();
    const key=[channel,attempt,retry,status,host,state,upstreamID,r?.created_at||0].join('|');
    if(seen.has(key))return; seen.add(key);
    const channelText=channel?`渠道 ${channel}`:'未绑定渠道';
    const hostText=host?` · ${host}`:'';
    const attemptText=attempt?` · attempt ${attempt}`:(retry?` · 第 ${retry} 次尝试`:'');
    const statusText=status?` · HTTP ${status}`:'';
    const idText=upstreamID?` · 上游 ID ${upstreamID}`:'';
    out.push({text:channelText+hostText+attemptText+statusText+idText+(state?` · ${state}`:''),tone});
  };
  for(const r of (g.rows||[]).slice().sort(compareRequestRows)){
    const fields=r.diagnostic_facts?.fields||{};
    const role=fields.diagnostic_log_role?.value||'';
    const tags=r.anomaly_tags||[],p=protocolFacts(r);
    const state=r.type===5?'错误日志':tags.map(t=>anomalyTagLabel(r,t)).join(' + ')||p.responseStatus||p.streamEndReason||role;
    const failed=r.type===5||tags.includes('response_failed')||tags.includes('protocol_failed');
    const complete=p.responseStatus==='completed'&&!r.protocol_facts?.conflict;
    const tone=failed?'failed':complete&&!tags.length?'success':'';
    add(r,fields.attempt_channel_id?.value||r.channel_id,fields.attempt_id?.value,fields.retry_attempt?.value,
      r.protocol_facts?.upstream_http_status||r.upstream_status_code,fields.actual_upstream_host?.value,state,
      p.upstreamRequestID,tone);
  }
  return out;
}

// compareRequestRows 按后端同一排序键 (created_at,id) 比较请求内日志。
// 只比 created_at 会在同一秒内把较小 id 的旧记录当成最终结果。
function compareRequestRows(a,b){
  const at=+a?.created_at||0,bt=+b?.created_at||0;
  if(at!==bt)return at-bt;
  return (+a?.id||0)-(+b?.id||0);
}

// requestOutcome 只描述当前可见日志，不判断请求最终结果。
// /logchain/requests 会按异常类型、时间、渠道等筛选并分页；即使 has_more=false
// 或指定了 Request ID，也不能证明重试成功的消费日志已取全。CloudWatch 证据齐全
// 同样不代表 NewAPI 日志链路完整。取得独立的完整链路证明之前不能写“最终成功/失败”。
// 可见记录仍按 (created_at,id) 取最后一条，保证同秒重试不会取到旧状态。
function requestOutcome(g){
  const last=g.rows.reduce((a,b)=>(compareRequestRows(b,a)>0?b:a),g.rows[0]);
  if(!last)return {text:'—',cls:''};
  const prefix='当前可见日志的最后状态：';
  if(last.type===5){
    const code=+last.upstream_status_code||0;
    return {text:prefix+'错误'+(code?' · HTTP '+code:''),cls:'lc-req-bad'};
  }
  const tags=last.anomaly_tags||[];
  if(tags.length){
    // 不写“已记账”：这些异常里既有扣费未交付，也有未交付且未扣费（quota=0），
    // 说成已记账会让人以为一定扣了钱。只说“写了消费日志但有异常”，具体看标签。
    return {text:prefix+'消费日志 · '+tags.map(t=>anomalyTagLabel(last,t)).join(' + '),cls:'lc-req-warn'};
  }
  return {text:prefix+'消费日志，无已知异常标签',cls:'lc-req-ok'};
}

// requestGroupHTML 请求组的归属说明行。它不替代逐条记录，只说明这些记录属于同一请求。
function requestGroupHTML(g){
  const {count,unbound}=requestAttempts(g);
  const attemptLabel=(count?nfmt(count)+' 次已绑定尝试':'尝试数待确认')+(unbound?' · '+nfmt(unbound)+' 条未绑定':'');
  const outcome=requestOutcome(g);
  const first=g.rows.reduce((a,b)=>(compareRequestRows(b,a)<0?b:a),g.rows[0]);
  const member=(first&&(first.member||first.user_id))||'—';
  // 不同 Request ID 的日志可能交错，任意组都可能跨页，不只是最后一组。
  // 即使没有更多页，筛选仍可能排除成功日志；这不是完整链路证明。
  const partial=lc.hasMore;
  // Request ID 明文不在归属行展示：它对判读没有帮助，还会把这一行挤长。
  // 归并依据仍然只有 Request ID（见 groupRequests），逐条记录里也照旧能查到原值。
  // 但“这条根本没有 Request ID、无法关联”是判读事实，必须保留提示，
  // 否则一条独立成组的记录会被误读成“这个请求只发生过一次”。
  const idText=g.unlinkable
    ? '<span class="lc-req-noid" title="该记录没有 Request ID，无法与其它记录关联为同一请求；不按时间或客户猜测归并">无 Request ID · 不可关联</span>'
    : '';
  const attemptsHTML=requestAttemptEvidence(g).map(x=>`<span class="lc-req-attempt ${x.tone}">${esc(x.text)}</span>`).join('');
  return '<tr class="lc-reqhead"><td colspan="8">'+
    '<span class="lc-req-user">'+esc(String(member))+'</span>'+
    '<span class="lc-req-meta">'+attemptLabel+' · '+nfmt(g.rows.length)+' 条日志</span>'+
    (idText?'<span class="lc-req-meta">'+idText+'</span>':'')+
    '<span class="lc-req-outcome '+outcome.cls+'" title="只包含当前筛选和已加载的日志；成功记录可能被过滤，未取得完整请求链路">'+esc(outcome.text)+'</span>'+
    (partial?'<span class="lc-req-partial" title="本页已到上限，该请求可能还有未取回的记录">该请求可能不完整</span>':'')+
    (attemptsHTML?'<div class="lc-req-attempts" aria-label="逐次尝试">'+attemptsHTML+'</div>':'')+
    '</td></tr>';
}

function rowHTML(r){
  const id=String(r.id);
  const isErr=r.type===5;
  const isAnom=(r.anomaly_tags||[]).length>0;
  const open=lc.expanded.has(id);
  // 错误红底、异常黄底。错误优先：一条 type=5 即使带异常标签也按错误显示，
  // 因为它是明确失败，比"成功但有问题"更紧急。
  const cls=[isErr?'lc-err':(isAnom?'lc-anom':''),open?'lc-open':''].filter(Boolean).join(' ');
  const tds=[
    `<td class="lc-cust"><div>${esc(r.member||('#'+r.user_id))}</div><div class="lc-sub">ID ${esc(r.user_id)}</div></td>`,
    `<td>${esc(r.token_name||'—')}</td>`,
    `<td>${r.group?`<span class="gtag">${esc(r.group)}</span>`:'—'}</td>`,
    `<td>${modelCell(r)}</td>`,
    `<td class="lc-up">${upstreamCell(r)}</td>`,
    `<td class="lc-fault">${faultCell(r)}</td>`,
    `<td class="lc-ct">${contentCell(r)}${endReasonHTML(r)}${anomalyTagsHTML(r)}</td>`,
    // 时间放最后一列，精确到时分（用户明确要求）；hover 看到秒与完整日期。
    `<td class="lc-time" title="${esc(fullTime(r.created_at))}"><b>${esc(hhmm(r.created_at))}</b><div class="lc-sub">${esc(hhmmss(r.created_at).slice(-2))}s</div></td>`
  ].join('');
  let html=`<tr data-lc-id="${esc(id)}" class="${cls}">${tds}</tr>`;
  if(open)html+=detailHTML(r,id);
  return html;
}

function diagnosticMissingText(missing){
  const states={not_queried:'待精确补查',no_exact_request_evidence:'精确请求证据未找到',not_recorded_in_queried_evidence:'本次完整查询的证据未记录',identity_or_attempt_not_proven:'请求或尝试归属尚未证实',source_query_timeout:'补查超时',source_query_truncated:'补查结果被截断，尚不能确认未记录',source_payload_truncated:'源端错误对象已截断，不能确认字段未记录',source_parse_incomplete:'命中日志尚有解析失败，需先补全解析',source_query_incomplete:'来源查询尚未完成',source_query_unavailable:'补查来源不可用',source_query_disabled:'来源未启用',source_query_access_denied:'来源无读取权限',source_query_throttled:'来源限流'};
  const results=Object.entries(missing.source_results||{}).map(([source,status])=>source+'：'+(states[status]||status)).join(' / ');
  return [missing.reason,states[missing.status]||missing.status,results||missing.sources?.join(' / '),missing.record_at,missing.available_from].filter(Boolean).join('；');
}

function rowDiagnosticDisplay(r,d=r.diagnosis){
  const shared=r.fault_evidence||{},level=shared.evidence_level||d?.evidence_level;
  const faultClass=shared.fault_class||d?.fault_class;
  const code=shared.responsibility||d?.responsibility_code;
  const missing=new Map();
  for(const item of d?.missing||[]){
    if(item.field)missing.set(item.field,['待补：'+item.field,diagnosticMissingText(item)||'当前判定缺少该字段']);
  }
  for(const field of shared.missing||[]){
    if(field&&!missing.has(field))missing.set(field,['统一待补：'+field,'当前统一判定缺少该字段']);
  }
  return {reason:rowFaultReason(r,d),classLabel:FAULT_CLASS_LABEL[faultClass]||faultClass,responsibility:d?.responsibility||RESPONSIBILITY_LABEL[code]||code,
    state:d?.cause_known===true?'原因已明确':d?.cause_known===false?'原因待补证':'',level:EVIDENCE_LEVEL_LABEL[level]||level,missing:[...missing.values()]};
}

// 协议事实来自管理员专用的紧凑投影。不同版本的后端可能把它放在
// protocol_facts、protocol 或行级字段中，页面只读取已落库的值，不根据
// HTTP 状态、模型名、渠道名或耗时补造协议结论。
function protocolFacts(r){
  const p=r.protocol_facts||r.protocol||r.protocol_status||{};
  const pick=(...keys)=>{
    for(const key of keys){
      const value=p[key]??r[key];
      if(value===undefined||value===null||value==='')continue;
      if(typeof value==='object'&&value.value!==undefined)return value.value;
      return value;
    }
    return '';
  };
  const bool=(...keys)=>{
    const value=pick(...keys);
    return value===true||value==='true'||value===1||value==='1'?'是':value===false||value==='false'||value===0||value==='0'?'否':'';
  };
  const rawStatus=pick('protocol_result','response_status');
  const responseStatus=['completed','failed','incomplete','in_progress','queued','cancelled'].includes(rawStatus)?rawStatus:'';
  return {
    responseStatus,
    terminalEvent:pick('terminal_event_type'),
    incompleteReason:pick('incomplete_reason'),
    rejectReason:pick('reject_reason'),
    streamEndReason:pick('stream_end_reason','end_reason'),
    failureStage:pick('failure_stage'),
    transportError:pick('transport_error'),
    cancelSource:pick('cancel_source'),
    layerStatuses:pick('layer_statuses','http_statuses'),
    upstreamRequestID:p.conflict||r.diagnostic_conflict||r.fault_evidence?.conflict?'':pick('upstream_request_id','provider_request_id','model_provider_request_id'),
    receivedHeaders:bool('received_response_headers','response_headers_received','headers_received'),
    receivedEvent:bool('received_first_event','first_event_received'),
    receivedContent:bool('received_first_content','first_content_received','content_received'),
    producedContent:bool('produced_content','has_content'),
    responseStatusSource:pick('response_status_source','http_status_source')
  };
}

function protocolHTTPLayers(r){
  const p=r.protocol_facts||{},edge=r.edge_evidence_mode==='verified'?r.root_edge_evidence:null;
  const layers=[['入口 HTTP',p.edge_http_status],['NewAPI 对入口 HTTP',p.newapi_http_status],['上游 HTTP',p.upstream_http_status||r.upstream_status_code]];
  const rootEdge=p.root_edge_http_status||edge?.status;
  const rootNewAPI=p.root_newapi_http_status||(edge?.upstream_attempts<=1?edge.upstream_status:null);
  if(rootEdge)layers.push(['根请求入口 HTTP（Nginx）',rootEdge]);
  if(rootNewAPI)layers.push(['根请求 NewAPI 对入口 HTTP（Nginx）',rootNewAPI]);
  return layers;
}

function protocolTimingEntries(r){
  const pf=r.protocol_facts||{};
  const entries=[];
  if(r.is_stream)entries.push(['首字耗时（NewAPI FRT）',r.frt_ms]);
  for(const [key,label] of [['first_byte_ms','首字节'],['first_event_ms','首个可用事件'],['first_content_ms','首个可用内容'],['last_content_ms','最后内容']]){
    if(r.is_stream||pf[key]!=null)entries.push([label+'耗时',pf[key]]);
  }
  return entries.map(([label,ms])=>[label,ms==null?'未记录':ms+' ms']);
}

function attributionEvidenceTruncated(r){
  return r.diagnostic_facts?.truncated===true||r.diagnostic_facts?.fields?.error_truncated?.value==='true'||
    r.fault_evidence?.error_truncated===true||r.diagnosis?.error_truncated===true;
}

function diagnosticCopyText(r){
  const p=protocolFacts(r),d=r.diagnosis||{};
  const facts=r.protocol_facts||{};
  const verdict=rowDiagnosticDisplay(r);
  const attempt=r.diagnostic_conflict||facts.conflict||r.fault_evidence?.conflict?'':r.diagnostic_facts?.fields?.attempt_id?.value||d.attempt_id;
  const entries=[
    ['时间',fullTime(r.created_at)],['模型',r.model_name],['本站分组',r.group],
    ['渠道',r.channel_name||r.channel_id],['本站 Request ID',r.request_id],['尝试 ID',attempt],['上游 Request ID',p.upstreamRequestID],
    ...protocolHTTPLayers(r),['协议结果',p.responseStatus],['终止事件',p.terminalEvent],
    ['错误对象状态',facts.upstream_error_status],
    ['未完成原因',p.incompleteReason],['连接结束',p.streamEndReason],['拒绝原因原值',p.rejectReason],
    ['总耗时',recordedDuration(r)],['输出 tokens',recordedOutput(r)],['失败阶段',p.failureStage],['传输错误',p.transportError],['取消来源',p.cancelSource],...protocolTimingEntries(r),
    ['错误码',d.error_code||r.fault_evidence?.error_code||facts.upstream_error_code||r.upstream_error_code],['上游错误类型',facts.upstream_error_type],
    ['责任方',verdict.responsibility],['当条日志原因',verdict.reason]
  ];
  if(r.type===2){
    entries.splice(7,0,['Quota',r.quota_present ? nfmt(r.quota) : '未记录'],['费用',r.quota_present ? usd(r.cost_usd) : '未记录']);
  }
  if(verdict.state)entries.push(['原因状态',verdict.state]);
  if(verdict.classLabel)entries.push(['统一故障类别',verdict.classLabel]);
  if(verdict.level)entries.push(['统一证据等级',verdict.level]);
  entries.push(...verdict.missing);
  if(attributionEvidenceTruncated(r))entries.push(['归因证据截断','是']);
  if(r.registered_upstream_group)entries.push(['上游登记分组',r.registered_upstream_group]);
  return entries.map(([label,value])=>label+'：'+(value==null||value===''?'未记录':value)).join('\n');
}

function detailHTML(r,id){
  const kv=[];
  const add=(k,v,title)=>{if(v!==''&&v!=null)kv.push(`<div class="lc-kv"><span${title?` title="${esc(title)}"`:''}>${esc(k)}</span><b>${esc(v)}</b></div>`)};
  // addHTML 与 add 的唯一差别：value 不转义。
  // **只允许传本文件内构造的固定片段**（如置信度色块），绝不可传接口返回的字段值——
  // 那些要走 add。上游错误原文里可能带 < > 之类字符，不转义就是 XSS 面。
  const addHTML=(k,html,title)=>{if(html)kv.push(`<div class="lc-kv"><span${title?` title="${esc(title)}"`:''}>${esc(k)}</span><b>${html}</b></div>`)};
  add('请求 ID',r.request_id||'—','new-api logs.request_id，可用它跟上游对账');
  add('类型',r.type_name||String(r.type));
  add('发生时间',fullTime(r.created_at));
  add('总耗时',recordedDuration(r));
  add('流式',r.is_stream?'是':'否');
  add('输入 tokens',nfmt(r.prompt_tokens));
  add('输出 tokens',recordedOutput(r));
  if(r.cache_read_tokens)add('缓存读 tokens',nfmt(r.cache_read_tokens));
  // 费用仅消费(type=2)有意义：其它类型 quota 恒为 0，显示 $0.00 会误导对账。
  if(r.type===2){
    add('Quota',r.quota_present ? nfmt(r.quota) : '未记录','来源 quota。未记录表示 SQL NULL，0 表示真实零值');
    add('费用',r.quota_present ? usd(r.cost_usd) : '未记录');
  }
  if(r.request_path)add('请求路径',r.request_path);
  const protocol=protocolFacts(r);
  if(attributionEvidenceTruncated(r))add('归因证据截断','是');
  for(const [label,value] of protocolHTTPLayers(r))add(label,value||'未记录');
  if(r.registered_upstream_group)add('上游登记分组',r.registered_upstream_group);
  const pf=r.protocol_facts||{};
  if(pf.upstream_error_recorded)add('同次尝试的上游错误','已记录');
  if(pf.upstream_error_code)add('上游错误码',pf.upstream_error_code);
  if(pf.upstream_error_type)add('上游错误类型',pf.upstream_error_type);
  if(pf.upstream_error_status)add('错误对象状态',pf.upstream_error_status);
  if(pf.identity_conflict)add('请求身份冲突','是');
  if(pf.attempt_conflict)add('尝试冲突','是');
  for(const [label,value] of protocolTimingEntries(r))add(label,value);
  for(const [key,label] of [['parse_failed','解析失败'],['truncated','原始证据截断'],['query_truncated','查询未读完'],['partial','来源未查全'],['source_parse_incomplete','来源解析未完成'],['conflict','身份、尝试或协议事实冲突']]){
    if(pf[key])add(label,'是');
  }
  if(protocol.responseStatus)add('协议结果',protocol.responseStatus,'协议结果与 HTTP 状态分开记录，未记录时不补写');
  if(protocol.terminalEvent)add('终止事件',protocol.terminalEvent);
  if(protocol.incompleteReason||protocol.responseStatus==='incomplete'||protocol.terminalEvent==='response.incomplete')add('未完成原因',protocol.incompleteReason||'原因未记录');
  if(protocol.rejectReason)add('拒绝原因原值',protocol.rejectReason);
  if(protocol.layerStatuses)add('分层 HTTP 状态',protocol.layerStatuses,'入口、平台和上游状态分别保留，不能互相代填');
  if(protocol.responseStatusSource)add('状态记录来源',protocol.responseStatusSource);
  if(protocol.receivedHeaders)add('已收到响应头',protocol.receivedHeaders);
  if(protocol.receivedEvent)add('已收到首个事件',protocol.receivedEvent);
  if(protocol.receivedContent)add('已收到首个内容',protocol.receivedContent);
  if(protocol.producedContent)add('已经产生内容',protocol.producedContent);
  if(protocol.failureStage)add('失败阶段',protocol.failureStage);
  if(protocol.transportError)add('传输错误',protocol.transportError);
  if(protocol.cancelSource||protocol.streamEndReason==='client_gone')add('取消来源',protocol.cancelSource||'未记录');
  if(protocol.upstreamRequestID)add('上游 Request ID',protocol.upstreamRequestID);
  // 流状态三项。end_reason 原值直出。EOF 只表示读取结束，缺少
  // completed 信号时不能在页面上写成最终正常完成。
  if(protocol.streamEndReason)add('流结束原因',protocol.streamEndReason,'原值。仅有 eof 且没有 completed 终态时，不能确认协议已正常完成');
  if(r.stream_error_count)add('流错误计数',nfmt(r.stream_error_count));
  // 归因放在展开区里完整展示依据：表格列受宽度限制只能靠 title，
  // 而依据是复核这条推断的唯一材料，不该只在悬停时才可见。
  const verdict=rowDiagnosticDisplay(r);
  if(verdict.state)add('原因状态',verdict.state);
  if(verdict.classLabel)add('统一故障类别',verdict.classLabel);
  if(verdict.level)add('统一证据等级',verdict.level);
  for(const [label,value] of verdict.missing)add(label,value);
  if(r.diagnosis){
    const d=r.diagnosis, actor={ours:'平台人员',upstream:'上游服务方',downstream:'客户/客户端',network:'网络/CDN 运维',unknown:'待确认'};
    add('错误原因',verdict.reason,d.cause_known?'已按错误语义明确原因；补取定位字段不会撤销已知原因':'保留已知错误现象，继续补取具体原因');
    add('责任方',verdict.responsibility,'与错误产生层、执行处理建议的人分别记录');
    add('错误产生层',d.error_layer);
    add('处理建议',d.action,'执行方：'+(d.action_owners||[]).map(x=>actor[x]||x).join(' / '));
    add('建议执行方',(d.action_owners||[]).map(x=>actor[x]||x).join(' / '));
    add('判定依据',d.basis);
    const shared=r.fault_evidence;
    if(shared){
      if(shared.error_code)add('统一错误码',shared.error_code);
      if(shared.upstream_status)add('统一状态码','HTTP '+shared.upstream_status);
      if(shared.failure_stage)add('失败阶段',shared.failure_stage);
    }
    for(const [name,f] of Object.entries(r.diagnostic_facts?.fields||{})){
      const provenance=`${f.source||'来源未记录'} · ${f.observed_at?fullTime(f.observed_at):'时间未记录'} · ${f.scope==='current_config'?'当前配置，不能代表请求当时':'请求发生时记录'}`;
      addHTML(name,`<b>${esc(f.value)}</b><span class="lc-sub">${esc(provenance)}</span>`);
    }
    for(const [index,e] of (r.diagnostic_facts?.errors||[]).entries()){
      const parts=[e.message,e.code&&'code='+e.code,e.type&&'type='+e.type,e.param&&'param='+e.param,e.status&&'HTTP '+e.status,e.payload_status&&'错误对象状态 '+e.payload_status].filter(Boolean);
      const provenance=`${e.source||'来源未记录'} · ${e.observed_at?fullTime(e.observed_at):'时间未记录'} · ${e.path||''} · 有界脱敏内容`;
      if(parts.length)addHTML('错误证据 '+(index+1),`<b>${esc(parts.join(' · '))}</b><span class="lc-sub">${esc(provenance)}</span>`);
    }
  }else if(r.fault||r.fault_evidence){
    const m=FAULT_LABEL[r.fault];
    const confText={high:'可信度高',mid:'可信度中',low:'可信度低（样本不足或判据模糊）',none:'—'}[r.fault_confidence]||'—';
    if(r.fault)add('疑似责任方',(m?m.t:r.fault)+'（'+confText+'）',
      '这是我方规则对事实的**推断**，不是 new-api 或上游写下的事实。判断依据见下一行');
    if(verdict.reason)add('错误原因',verdict.reason,'给排障人员直接看的原因摘要；原始错误和机器判据仍在下方保留');
    if(r.fault_why)add('归因依据',r.fault_why,'规则据此得出上面的结论，请据此复核');
    const shared=r.fault_evidence;
    if(shared){
      add('统一责任',RESPONSIBILITY_LABEL[shared.responsibility]||shared.responsibility||'证据不足，责任待判');
      if(shared.error_code)add('统一错误码',shared.error_code);
      if(shared.upstream_status)add('统一状态码','HTTP '+shared.upstream_status);
      if(shared.failure_stage)add('失败阶段',shared.failure_stage);
    }
  }
  const idOwner={platform:'平台',upstream:'上游（中转/模型商未细分）',upstream_relay:'上游中转',model_provider:'模型商',unknown:'归属待确认'};
  const idStatus={bound:'已绑定',unattributed:'归属待确认',ambiguous:'多个候选',conflict:'归属冲突',retry_conflict:'请求尝试冲突'};
  for(const [index,id] of (r.diagnostic_facts?.request_ids||[]).entries()){
    const provenance=[idOwner[id.owner]||'归属待确认',idStatus[id.status]||'待确认',id.reason,id.source,id.observed_at?fullTime(id.observed_at):'时间未记录',id.attempt_id&&'尝试：'+id.attempt_id].filter(Boolean).join(' · ');
    addHTML('原文/证据 Request ID '+(index+1),`<b>${esc(id.value)}</b><span class="lc-sub">${esc(provenance)}</span>`);
  }
  if(r.diagnostic_facts?.request_ids_truncated)add('Request ID 解析范围','内容或候选数量超出解析上限，不能证明唯一性，不自动关联');
  // 上游侧视角。紧接归因之后：它是归因的证据来源——上游自己怎么记这次失败，
  // 比我方对状态码和原文的解读更有力。
  //
  // ★ 四档必须视觉上分得开 ★
  // exact 是铁证（双方嵌同一模型商 id），probable 只是推断。
  // 混在一起显示会让人拿推断当证据，照着别的请求的上游日志解释眼前的故障。
  if(Array.isArray(r.diagnostic_facts?.attempts)&&r.diagnostic_facts.attempts.length){
    const attemptRows=r.diagnostic_facts.attempts.map((a,index)=>{
      const f=a.facts?.fields||{}, status=f.upstream_http_status?.value||'';
      const host=f.actual_upstream_host?.value||f.actual_upstream_url?.value||'';
      const upstream=f.upstream_request_id?.value||f.upstream_relay_request_id?.value||f.model_provider_request_id?.value||'';
      const error=(a.facts?.errors||[]).map(e=>[e.message,e.code&&('code='+e.code),e.payload_status&&('错误对象状态 '+e.payload_status)].filter(Boolean).join(' · ')).filter(Boolean).join(' / ');
      const parts=[`#${a.ordinal||index+1}`,a.channel_id&&('渠道 '+a.channel_id),host,a.attempt_id&&('attempt '+a.attempt_id),/^[1-5][0-9]{2}$/.test(status)&&('HTTP '+status),upstream&&('上游 ID '+upstream),error].filter(Boolean);
      return `<div class="lc-attempt-evidence"><b>${esc(parts.join(' · '))}</b><span class="lc-sub">${esc(a.source||'source')} · ${a.observed_at?esc(fullTime(a.observed_at)): '观察时间未记录'}</span></div>`;
    }).join('');
    addHTML('逐次尝试',attemptRows,'按平台 Request ID → 上游 Request ID → attempt → 渠道分开保留；不同渠道重试不会互相覆盖');
  }
  const um=r.upstream_match;
  // 四档全显示，含 none。
  //
  // ★ 原先跳过 none，那是错的 ★
  // 「没找到对应」与「压根没查（采集未开）」在页面上表现一致——都是什么都不显示。
  // 于是看的人无法判断该不该去查采集。显式给出 none 才区分得开，
  // 而 not_applicable 更进一步说明「不必去查」。
  if(um&&um.confidence){
    const c=CORRELATE_LABEL[um.confidence]||{t:um.confidence,cls:''};
    addHTML('上游关联',`<span class="lc-corr ${c.cls}">${esc(c.t)}</span>`,c.tip);
    if(um.why)add('关联依据',um.why,'据此判断该不该相信下面的上游信息');
    if(um.confidence==='ambiguous'){
      // 多义时不给具体某条——给了就是在猜。但「候选涉及几个上游渠道」是真信息：
      // 都落在同一个渠道说明那个渠道在批量出错；散在多个渠道则指向上游整体。
      add('候选条数',nfmt(um.candidate_count)+' 条',
        '上游在相近时刻有多条同模型同状态码的错误，无法唯一对应，故不展示具体内容');
      if(um.candidate_channels)add('候选涉及渠道',um.candidate_channels,
        '这些候选分布在上游的哪几个渠道。集中在一个说明该渠道在批量出错');
    }else{
      if(um.upstream_channel_name)add('上游用的渠道',um.upstream_channel_name,
        '**上游自己**用了它哪个渠道去打——我方日志里没有这个信息');
      // ★★ 状态码 / 错误码 / 错误类型 / 原文只在**与我方不一致**时才显示 ★★
      //
      // 2026-08-28 实测 33 条 exact 匹配：这四项两侧**全部逐字相同**。
      // 机制是上游把返回给我方的响应体原样记进自己的日志，我方也原样记进
      // content——两边记的是同一个字符串。所以无条件显示等于让人把同一句话
      // 读两遍，还会误以为拿到了上游的内部诊断。
      //
      // 但**不一致时必须显示**：那说明上游记的与它告诉我方的不是一回事，
      // 那种矛盾本身就是重要线索，不能因为"通常相同"就藏起来。
      if(um.upstream_status_code&&um.upstream_status_code!==r.upstream_status_code){
        add('上游状态码（与我方不一致）',String(um.upstream_status_code),
          '我方记的是 '+(r.upstream_status_code||'—')+'，上游自己记的是这个');
      }
      if(um.upstream_error_code&&um.upstream_error_code!==(r.upstream_error_code||'')){
        add('上游错误码（与我方不一致）',um.upstream_error_code,
          '我方记的是 '+(r.upstream_error_code||'—'));
      }
      // 上游侧原文不放这里：它是长文本，塞进 kv 行会撑破布局。
      // 改为紧跟「上游返回原文」下方的独立折叠块，见 upstreamRawBlock。
      // 耗时差是这一跳的开销。只在有差值时给——相同就没有信息量。
      const dt=(r.use_time||0)-(um.upstream_use_time||0);
      if(um.upstream_use_time&&dt!==0){
        add('两侧耗时',dur(r.use_time)+' / 上游 '+dur(um.upstream_use_time),
          '差值 '+dur(Math.abs(dt))+'，即我方到上游这一跳的开销');
      }
    }
  }
  add('渠道 ID',r.channel_id?String(r.channel_id):'（未打到渠道）');
  if(r.channel_vendor)add('厂商',r.channel_vendor);
  if(r.upstream_domain)add('渠道快照主域名',r.upstream_domain,'当前渠道快照，不代表请求发生时的实际转发地址');

  const edge=r.root_edge_evidence||r.edge_evidence||null;
  let edgeBlock='';
  if(edge){
    const root=!!r.root_edge_evidence;
    const verified=root?r.edge_evidence_mode==='verified':!!r.edge_evidence_verified;
    const label=verified?(root?'已验证入口证据（根请求 · Nginx）':'已验证入口证据（同次尝试 · Nginx）'):'灰度入口证据（根请求 · 关联未验收）';
    const statuses=(()=>{try{return JSON.parse(edge.upstream_statuses||'[]').join(' → ')}catch(_){return ''}})();
    // ★ 这里的 "upstream" 是 Nginx 视角的上游，也就是 NewAPI 进程本身，
    // **不是模型供应商**。原先写成"上游耗时"会被读成"我方访问供应商用了多久"，
    // 据此判断供应商慢是错的。标签必须点明观察方向。
    //
    // 也不做任何相减：入口总耗时减去等待 NewAPI 的时间既不等于客户网络耗时
    // （客户端上传、TLS 都不在这段里），也不等于供应商处理时间。
    const rows=[
      ['入口节点',edge.node||'—'],['入口返回状态',String(edge.status||'—')],
      ...(edge.request_length!=null?[['入口请求字节（含请求头）',nfmt(edge.request_length)]]:[]),
      ['Nginx→NewAPI 状态序列',statuses||String(edge.upstream_status||'—')],
      ['入口观察总耗时',(edge.request_ms||0)+'ms'],
      ['Nginx 等待 NewAPI 耗时',edge.upstream_present?(edge.upstream_ms||0)+'ms':'—'],
      ['Nginx→NewAPI 连接/首包',(edge.connect_ms||0)+'ms / '+(edge.header_ms||0)+'ms'],
      ['入口交付完成情况',edge.completion||'—'],
      ['NewAPI→供应商网络分段','未采集'],
      ['客户端 DNS/TLS/上传','未采集']
    ];
    edgeBlock=`<section class="lc-edge ${verified?'verified':'pilot'}"><div class="lc-raw-head"><span>${esc(label)}</span></div>`+
      `<div class="lc-kvs">${rows.map(x=>`<div class="lc-kv"><span>${esc(x[0])}</span><b>${esc(x[1])}</b></div>`).join('')}</div>`+
      `<div class="lc-sub">这些计时来自 Nginx 入口视角，其中「NewAPI」即本站应用进程，不是模型供应商；`+
      `不可据此推断供应商处理时长或客户网络延迟。</div>`+
      `${verified?'':'<div class="lc-sub">pilot 仅用于核对 Request ID 覆盖率，不能据此自动改变责任归因。</div>'}</section>`;
  }

  const raw=r.content||'';
  // 标题按行的性质给：大多数 type=2 content 是计费摘要；B2 的 content 则是
  // new-api 写下的异常事实，必须如实标成异常记录而不是“计费摘要”。
  const rawTitle=r.type===2
    ? ((r.anomaly_tags||[]).includes('undelivered_unbilled')?'消费异常记录（logs.content）':'计费摘要（logs.content，非上游返回）')
    : '错误原文（logs.content，保留原始记录）';
  const rawBlock=raw
    ? `<div class="lc-raw-head">
         <span>${esc(rawTitle)}</span>
         <button type="button" class="lc-copy" data-lc-copy="${esc(raw)}">复制</button>
       </div>
       <pre class="lc-raw">${esc(raw)}</pre>`
    : `<div class="lc-sub" style="margin-top:8px">这条记录没有 content。</div>`;

  // 上游侧的错误日志原文，紧跟我方原文之后——两者是同一次失败的两侧视角，
  // 挨着放才能一眼对比。
  //
  // ★ 用折叠而不是「相同就隐藏」★
  // 实测 33 条 exact 匹配里两侧原文**逐字相同**，曾据此改成只在不一致时显示。
  // 但那样一行凭空消失，与「压根没拿到上游日志」无法区分——正是
  // docs/aimustkonw.md 那条「缺失绝不显示为零」要防的。
  // 折叠既不占地方，标题又如实说明了核对结果。
  const um2=r.upstream_match;
  const uc=um2&&um2.upstream_content||'';
  const ucSame=uc&&uc.trim()===(r.content||'').trim();
  let upstreamRawBlock='';
  if(uc){
    const head=ucSame
      ? '上游侧错误日志原文（已逐字核对，与我方一致）'
      : '⚠ 上游侧错误日志原文（与我方不一致，值得追查）';
    upstreamRawBlock=`<details class="lc-upraw${ucSame?'':' lc-upraw-diff'}">`+
      `<summary class="lc-upraw-head">${esc(head)}</summary>`+
      `<pre class="lc-raw">${esc(uc)}</pre></details>`;
  }

  // end_error 是流中断的错误原文（如 "context canceled"）。单独一块展示，
  // 不混进上面的 content —— 两者来源不同：content 是 new-api 记的上游返回，
  // end_error 是流传输层的失败原因。
  //
  // 客户排障只用清单中的具体错误语义解释 end_error；共享统计仍按
  // end_reason 等原有结构化字段分类，不因自由文本关键词改变口径。
  const endErrBlock=r.end_error
    ? `<div class="lc-raw-head" style="margin-top:10px">
         <span>流中断错误原文（logs.other.end_error）</span>
         <button type="button" class="lc-copy" data-lc-copy="${esc(r.end_error)}">复制</button>
       </div>
       <pre class="lc-raw">${esc(r.end_error)}</pre>`
    : '';

  // 用 data 属性 + 事件委托，不用内联 onclick：
  // 内联写法要把域名插进 HTML 属性里的 JS 字符串字面量，多一层转义面；
  // 且与复制按钮的处理方式不一致，容易漏改。
  const jump=r.upstream_domain
    ? `<button type="button" class="lc-jump" data-lc-jump="${esc(r.upstream_domain)}">在渠道管理中查看 ${esc(r.upstream_domain)}</button>`
    : '';

  // CloudWatch 全链路任务仍然只在人工点击后创建；翻页/展开不自动扫描。
  // 行内入口有精确 NewAPI Request ID，可复用当前业务候选并补齐入口、Worker、
  // 必要时的 RDS/Master 证据。敏感诊断由系统所有者显式勾选。
  let cwBlock='';
  if(lc.cloudWatchEnabled){
    const rid=r.request_id||'';
    const cwState=lc.cwState.get(id)||{};
    cwBlock=rid
      ? `<section class="lc-cw" data-lc-cw-box="${esc(id)}">
           <div class="lc-raw-head"><span>CloudWatch 全链路排障（按需任务）</span>
             <button type="button" class="lc-jump" data-lc-cw="${esc(id)}" ${cwState.loading?'disabled':''}>${cwState.loading?'排障中…':'开始全链路排障'}</button>
           </div>
           <label class="lc-sub"><input type="checkbox" data-lc-cw-sensitive="${esc(id)}" ${cwState.includeSensitive?'checked':''} ${cwState.loading?'disabled':''}> 同时查询客户网络诊断（只返回 IP HMAC、ASN、国家、客户端与 TLS 摘要）</label>
           <div class="lc-sub">点击后创建异步任务，按该请求前后各 2 分钟补齐 CloudFront、Worker 及按条件触发的 RDS/Master；不点不产生查询。</div>
           ${cloudWatchBlockBody(id)}
         </section>`
      : `<section class="lc-cw"><div class="lc-raw-head"><span>CloudWatch 全链路排障（按需任务）</span></div>
           <div class="lc-sub">这条记录没有 NewAPI Request ID，无法做精确关联，因此不提供按需查询。</div>
         </section>`;
  }

  return `<tr class="lc-detail" id="lc-detail-${esc(id)}"><td colspan="8">
    <div class="lc-kvs">${kv.join('')}</div>
    <button type="button" class="lc-copy" data-lc-copy="${esc(diagnosticCopyText(r))}">复制排障信息</button>
    ${edgeBlock}
    ${cwBlock}
    ${rawBlock}
    ${upstreamRawBlock}
    ${endErrBlock}
    ${jump?`<div style="margin-top:10px">${jump}</div>`:''}
  </td></tr>`;
}

// CloudWatch 按需查询状态文案。
//
// ★ empty 与 unavailable 必须分开写 ★
// 「查了，这个窗口内没有」和「查不了/没查到」是不同事实。混成一句
// 会让人把数据源故障读成"确认这条请求不存在"，那正是要避免的误判。
const CW_STATUS_LABEL={
  found:'已找到',
  empty:'该窗口内无匹配（不代表请求没有发生）',
  unavailable:'数据源不可用',
  access_denied:'无权限读取',
  throttled:'被 AWS 限流',
  timeout:'查询超时',
  cancelled:'查询已取消',
  disabled:'该来源未启用',
  invalid:'查询条件不被接受',
  skipped:'本次未查询'
};
const CW_LINKAGE_LABEL={exact:'精确关联',correlated:'高置信相关',ambiguous:'候选（不能据此定责）',inferred:'推断',unavailable:'缺少必要证据'};
const CW_TASK_STATUS_LABEL={queued:'排队中',running:'查询中',pending_delivery:'等待 CloudFront 日志投递',complete:'已完成',partial:'部分完成',failed:'查询失败',cancelled:'已取消'};

function sharedEvidenceLabel(e){
  if(e?.candidate)return '候选（未建立唯一关联，不能据此定责）';
  return CW_LINKAGE_LABEL[e?.evidence_level]||CW_LINKAGE_LABEL.unavailable;
}

function sharedSourceEvidenceLabel(events,source){
  const matched=events.filter(e=>e.source===source);
  if(!matched.length)return CW_LINKAGE_LABEL.unavailable;
  if(matched.some(e=>e.candidate))return sharedEvidenceLabel({candidate:true});
  const rank={unavailable:0,inferred:1,correlated:2,exact:3};
  const weakest=matched.reduce((a,b)=>(rank[a.evidence_level]??0)<=(rank[b.evidence_level]??0)?a:b);
  return sharedEvidenceLabel(weakest);
}

// 全链路结果对客户排障只保留两个答案：问题原因、问题位置。
// classification 是后端闭集枚举，不能把英文机器值直接丢给使用者。
const CW_FAULT_LOCATION_LABEL={
  client_disconnect_at_edge:'客户侧连接 / 边缘回传',
  client_or_network_disconnect:'客户网络 / 回传链路',
  database_error:'平台数据库（RDS）',
  platform_routing_rejection:'平台路由 / 可用渠道',
  upstream_5xx:'上游渠道',
  application_reached:'平台应用链路（Worker / NewAPI）',
  upstream_error:'上游渠道',
  platform_error:'平台配置 / 路由 / 运行时',
  downstream_disconnect:'客户侧连接',
  business_completed:'已记录消费，不能据此确认无故障',
  inconclusive:'暂无法确定（证据不足）'
};
const CW_ROW_FAULT_LOCATION={upstream:'上游渠道',ours:'平台自身',downstream:'客户侧连接 / 网络',unknown:'待判'};

// 独立入口不继承日志筛选、不依赖业务行；原始身份只留在表单和 POST 请求体。
const STANDALONE_INVESTIGATION='standalone-investigation';
const STANDALONE_INPUTS=['lcInvestigationFrom','lcInvestigationTo','lcInvestigationRequestID','lcInvestigationCloudFrontID','lcInvestigationUserID','lcInvestigationPath'];

function clearRowInvestigationStates(){
  for(const id of lc.cwState.keys()){
    if(id!==STANDALONE_INVESTIGATION)lc.cwState.delete(id);
  }
}

function retainVisibleRowState(rows){
  if(!lc.expanded.size&&!lc.cwState.size)return;
  const previous=new Map(lc.rows.map(r=>[String(r.id),r]));
  const retained=new Set();
  for(const row of rows){
    const old=previous.get(String(row.id));
    if(!old||old.request_id!==row.request_id||old.user_id!==row.user_id||old.created_at!==row.created_at||old.diagnostic_ref!==row.diagnostic_ref)continue;
    const previousAttempt=old.diagnostic_facts?.fields?.attempt_id?.value,attempt=row.diagnostic_facts?.fields?.attempt_id?.value;
    if(previousAttempt&&attempt&&previousAttempt!==attempt)continue;
    retained.add(String(row.id));
  }
  for(const id of lc.expanded)if(!retained.has(id))lc.expanded.delete(id);
  for(const id of lc.cwState.keys())if(id!==STANDALONE_INVESTIGATION&&!retained.has(id))lc.cwState.delete(id);
}

// 日历只选日期；时、分保持墙钟字符串，避免浏览器当地夏令时改写北京时间。
window.monitorMinuteCalendar=function(input,container,hour,minute){
  const calendar=window.flatpickr(input,{
    inline:true,appendTo:container,locale:'zh',dateFormat:'Y-m-d',disableMobile:true,monthSelectorType:'dropdown',
    parseDate:value=>{
      const [y,m,d]=String(value).split('-').map(Number);
      const date=new Date(0);date.setFullYear(y,m-1,d);date.setHours(12,0,0,0);
      return date;
    }
  });
  // flatpickr 的月份 Enter 事件会冒泡到年份处理器；只在本弹层阻止该误解析。
  calendar.monthsDropdownContainer?.addEventListener('keyup',e=>e.stopPropagation());
  for(const [field,count] of [[hour,24],[minute,60]]){
    field.innerHTML=Array.from({length:count},(_,n)=>{const v=String(n).padStart(2,'0');return '<option value="'+v+'">'+v+'</option>'}).join('');
  }
  return calendar;
};
let investigationCalendar=null,investigationTimeTarget='';

function closeInvestigationTimePicker(){
  investigationTimeTarget='';
  const dialog=$('lcInvestigationTimeDialog');
  if(dialog?.open)dialog.close();
}

function openInvestigationTimePicker(id){
  const input=$(id),dialog=$('lcInvestigationTimeDialog'),notice=$('lcInvestigationTimeNotice');
  if(!input||lc.cwState.get(STANDALONE_INVESTIGATION)?.loading)return;
  if(notice)notice.hidden=true;
  if(!window.flatpickr||!dialog?.showModal){
    if(notice){notice.textContent='日期选择组件不可用，请在时间框中用键盘输入完整日期、小时和分钟。';notice.hidden=false;}
    input.focus();
    return;
  }
  if(!investigationCalendar){
    investigationCalendar=window.monitorMinuteCalendar($('lcInvestigationDate'),$('lcInvestigationCalendar'),$('lcInvestigationHour'),$('lcInvestigationMinute'));
  }
  const value=investigationInputTime(input.value)?input.value:new Date(Date.now()+8*3600000).toISOString().slice(0,16);
  investigationCalendar.setDate(value.slice(0,10),false,'Y-m-d');
  $('lcInvestigationHour').value=value.slice(11,13);
  $('lcInvestigationMinute').value=value.slice(14,16);
  investigationTimeTarget=id;
  $('lcInvestigationTimeTitle').textContent=id==='lcInvestigationFrom'?'选择开始日期和时间':'选择结束日期和时间';
  dialog.showModal();
  // 初始焦点进入日历；弹层取消或确认时，浏览器会把焦点还给入口按钮。
  investigationCalendar.calendarContainer.querySelector('.selected')?.focus();
}

function applyInvestigationTimePicker(){
  const input=$(investigationTimeTarget),date=investigationCalendar?.selectedDates[0];
  if(!input||!date||lc.cwState.get(STANDALONE_INVESTIGATION)?.loading)return;
  const value=investigationCalendar.formatDate(date,'Y-m-d')+'T'+$('lcInvestigationHour').value+':'+$('lcInvestigationMinute').value;
  if(!investigationInputTime(value))return;
  input.value=value;
  closeInvestigationTimePicker();
}

function initStandaloneInvestigation(){
  for(const id of ['lcInvestigationFrom','lcInvestigationTo']){
    $(id+'Pick')?.addEventListener('click',()=>openInvestigationTimePicker(id));
  }
  // inline 日历会吃掉 Escape；弹层先处理，保证键盘可退出。
  $('lcInvestigationTimeDialog')?.addEventListener('keydown',e=>{
    if(e.key==='Escape'){e.preventDefault();e.stopPropagation();closeInvestigationTimePicker();}
  });
  $('lcInvestigationTimeApply')?.addEventListener('click',applyInvestigationTimePicker);
  $('lcInvestigationTimeCancel')?.addEventListener('click',closeInvestigationTimePicker);
  $('lcInvestigationTimeDialog')?.addEventListener('close',()=>{if(!$('lcInvestigationTimeDialog').open)investigationTimeTarget=''});
  window.addEventListener?.('pagehide',closeStandaloneInvestigation);
  $('lcInvestigationOpen')?.addEventListener('click',()=>{
    const panel=$('lcInvestigationPanel');
    if(!panel)return;
    panel.hidden=false;
    $('lcInvestigationOpen')?.setAttribute('aria-expanded','true');
    $('lcInvestigationFrom')?.focus();
  });
  $('lcInvestigationClose')?.addEventListener('click',closeStandaloneInvestigation);
  $('lcInvestigationForm')?.addEventListener('submit',e=>{
    e.preventDefault();
    return submitStandaloneInvestigation();
  });
  $('lcInvestigationResult')?.addEventListener('click',e=>{
    const cancel=e.target.closest('[data-lc-cw-cancel]');
    if(cancel)cancelCloudWatchInvestigation(STANDALONE_INVESTIGATION);
  });
}

function closeStandaloneInvestigation(preserveState=false){
  closeInvestigationTimePicker();
  investigationCalendar?.clear();
  for(const id of ['lcInvestigationHour','lcInvestigationMinute'])if($(id))$(id).value='';
  if($('lcInvestigationTimeNotice'))$('lcInvestigationTimeNotice').hidden=true;
  for(const id of STANDALONE_INPUTS)if($(id))$(id).value='';
  if($('lcInvestigationSensitive'))$('lcInvestigationSensitive').checked=false;
  if(preserveState!==true){
    if($('lcInvestigationPanel'))$('lcInvestigationPanel').hidden=true;
    $('lcInvestigationOpen')?.setAttribute('aria-expanded','false');
    lc.cwState.delete(STANDALONE_INVESTIGATION);
  }
  renderStandaloneInvestigation();
}

function investigationInputTime(value){
  // datetime-local 是显式北京时间，不按浏览器所在时区解释；拒绝 JS 自动修正的无效日期。
  if(!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(value))return null;
  const ms=Date.parse(value+':00+08:00');
  if(!Number.isFinite(ms)||new Date(ms+8*3600000).toISOString().slice(0,16)!==value)return null;
  return new Date(ms).toISOString();
}

function standaloneInvestigationPayload(){
  const value=id=>String($(id)?.value||'').trim();
  const from=investigationInputTime(value('lcInvestigationFrom')),to=investigationInputTime(value('lcInvestigationTo'));
  if(!from||!to)throw new Error('请填写完整的开始和结束时间（北京时间）。');
  const span=Date.parse(to)-Date.parse(from);
  if(span<=0||span>7200000)throw new Error('时间范围必须大于 0 且不超过 2 小时。');
  const requestID=value('lcInvestigationRequestID'),cloudFrontID=value('lcInvestigationCloudFrontID'),
    userID=value('lcInvestigationUserID'),path=value('lcInvestigationPath');
  if(!requestID&&!cloudFrontID&&!userID&&!path)throw new Error('请至少填写 Request ID、CloudFront ID、客户 ID 或 API 路径中的一项。');
  if(userID&&(!/^[1-9]\d*$/.test(userID)||!Number.isSafeInteger(Number(userID))))throw new Error('客户 ID 必须是可精确表示的正整数。');
  if(path&&(!path.startsWith('/')||path.length>1024||/[?#\u0000-\u001f\u007f]/.test(path)))throw new Error('请填写以 / 开头的 API 路径，不要包含查询参数、片段或控制字符。');
  return {schema_version:'observability.v1',from,to,timezone:'Asia/Shanghai',
    ...(requestID?{newapi_request_id:requestID}:{}),...(cloudFrontID?{cloudfront_request_id:cloudFrontID}:{}),
    ...(userID?{user_id:Number(userID)}:{}),...(path?{path}:{}),
    include_sensitive_diagnostics:!!$('lcInvestigationSensitive')?.checked,purpose:'独立全链路排障'};
}

async function submitStandaloneInvestigation(){
  if(lc.cwState.get(STANDALONE_INVESTIGATION)?.loading)return;
  let payload;
  try{payload=standaloneInvestigationPayload()}catch(err){
    lc.cwState.set(STANDALONE_INVESTIGATION,{loading:false,error:err.message});
    renderStandaloneInvestigation();return;
  }
  // 查询条件可能已改变，不能把上次查询结论留在新条件下。
  lc.cwState.delete(STANDALONE_INVESTIGATION);
  await createCloudWatchInvestigation(STANDALONE_INVESTIGATION,payload);
}

function renderStandaloneInvestigation(){
  const result=$('lcInvestigationResult');
  if(result)result.innerHTML=cloudWatchBlockBody(STANDALONE_INVESTIGATION);
  const loading=!!lc.cwState.get(STANDALONE_INVESTIGATION)?.loading;
  if($('lcInvestigationFields'))$('lcInvestigationFields').disabled=loading;
  if(loading)closeInvestigationTimePicker();
  if($('lcInvestigationSubmit')){
    $('lcInvestigationSubmit').disabled=loading;
    $('lcInvestigationSubmit').textContent=loading?'排障中…':'开始排障';
  }
}

async function loadCloudWatchEvidence(id){
  const row=(lc.rows||[]).find(x=>String(x.id)===String(id));
  if(!row||!row.request_id)return;
  const includeSensitive=!!document.querySelector(`[data-lc-cw-sensitive="${String(id).replace(/"/g,'')}"]`)?.checked;
  // 路径可帮助在生产库暂时不可用时查询入口日志，但只带符合接口边界的值；
  // 不合规路径直接省略，让精确 Request ID 仍能完成应用层排障。
  const rawPath=typeof row.request_path==='string'?row.request_path.trim():'';
  const safePath=rawPath&&rawPath.startsWith('/')&&rawPath.length<=1024&&!/[\u0000-\u001f\u007f]/.test(rawPath)?rawPath:'';
  const fields=row.diagnostic_facts?.fields||{};
  await createCloudWatchInvestigation(id,{newapi_request_id:row.request_id,at_unix:row.created_at,
    source_log_id:row.id,diagnostic_ref:row.diagnostic_ref,channel_id:row.channel_id||0,
    ...(Number.isSafeInteger(row.user_id)&&row.user_id>0?{user_id:row.user_id}:{}),
    ...(fields.attempt_id?.value?{attempt_id:fields.attempt_id.value}:{}),
    ...(fields.retry_attempt?.value?{retry_attempt:fields.retry_attempt.value}:{}),
    ...(safePath?{path:safePath}:{}),include_sensitive_diagnostics:includeSensitive,purpose:'客户单请求全链路排障'});
}

async function createCloudWatchInvestigation(id,payload){
  const prev=lc.cwState.get(id)||{};
  if(prev.loading)return;
  // 关闭后重开也不能复用序号，否则上一次迟到响应可能污染新任务。
  const seq=++lc.cwSequence;
  const includeSensitive=!!payload.include_sensitive_diagnostics;
  // A successful list reload replaces row objects after the backend has checked
  // their input fingerprint and publication TTL. An older poll belongs to the
  // rows visible at submission; it must not attach itself to the replacement.
  const submittedRows=new WeakSet(lc.rows);
  lc.cwState.set(id,{...prev,loading:true,seq,error:'',includeSensitive,investigationId:'',submittedRows});
  render();
  try{
    const r=await fetch('/logchain/investigations',{
      method:'POST',cache:'no-store',
      headers:{'Content-Type':'application/json','Accept':'application/json'},
      body:JSON.stringify(payload)
    });
    const data=await r.json().catch(()=>({}));
    const cur=lc.cwState.get(id)||{};
    if(cur.seq!==seq)return; // 迟到响应不覆盖更新的一次查询
    if(!r.ok){
      // 失败保留上一次成功结果：把已拿到的证据擦掉再显示报错，
      // 等于让人白查一次。错误单独一行提示，可直接重试。
      lc.cwState.set(id,{...cur,loading:false,error:data.error||('创建任务失败（HTTP '+r.status+'）')});
    }else{
      const investigationId=data.investigation_id||'';
      if(!investigationId)throw new Error('服务未返回排障任务 ID，请重试。');
      lc.cwState.set(id,{...cur,investigationId});
      render();
      pollCloudWatchInvestigation(id,investigationId,seq,+data.poll_after_ms||800);
      return;
    }
  }catch(err){
    const cur=lc.cwState.get(id)||{};
    if(cur.seq!==seq)return;
    lc.cwState.set(id,{...cur,loading:false,error:'创建任务失败：'+(err&&err.message?err.message:'网络错误')});
  }
  render();
}

const CW_TERMINAL=new Set(['complete','partial','failed','cancelled']);

async function pollCloudWatchInvestigation(id,investigationId,seq,delay){
  if(!investigationId)return;
  await new Promise(resolve=>setTimeout(resolve,Math.max(200,delay||800)));
  const before=lc.cwState.get(id)||{};
  if(before.seq!==seq||before.investigationId!==investigationId)return;
  try{
    const r=await fetch('/logchain/investigations/'+encodeURIComponent(investigationId),{cache:'no-store',headers:{Accept:'application/json'}});
    if(r.status===401){location.href='/login';return}
    const data=await r.json().catch(()=>({}));
    const cur=lc.cwState.get(id)||{};
    if(cur.seq!==seq||cur.investigationId!==investigationId)return;
    if(!r.ok){
      lc.cwState.set(id,{...cur,loading:false,error:data.error||('读取任务失败（HTTP '+r.status+'）')});
      render();return;
    }
    const done=CW_TERMINAL.has(data.status);
    lc.cwState.set(id,{...cur,loading:!done,result:data,resultRows:cur.submittedRows,error:''});
    applyInvestigationDiagnoses(data,cur.submittedRows);
    render();
    if(!done)pollCloudWatchInvestigation(id,investigationId,seq,data.status==='pending_delivery'?60000:800);
  }catch(err){
    const cur=lc.cwState.get(id)||{};
    if(cur.seq!==seq||cur.investigationId!==investigationId)return;
    lc.cwState.set(id,{...cur,loading:false,error:'读取任务失败：'+(err&&err.message?err.message:'网络错误')});
    render();
  }
}

async function cancelCloudWatchInvestigation(id){
  const st=lc.cwState.get(id)||{};
  if(!st.investigationId||!st.loading)return;
  try{
    const r=await fetch('/logchain/investigations/'+encodeURIComponent(st.investigationId)+'/cancel',{
      method:'POST',cache:'no-store',headers:{Accept:'application/json'}
    });
    const data=await r.json().catch(()=>({}));
    if(lc.cwState.get(id)?.seq!==st.seq)return;
    if(!r.ok)throw new Error(data.error||('取消失败（HTTP '+r.status+'）'));
    lc.cwState.set(id,{...st,seq:++lc.cwSequence,loading:false,result:data,resultRows:st.submittedRows,error:''});
    applyInvestigationDiagnoses(data,st.submittedRows);
  }catch(err){
    const cur=lc.cwState.get(id);
    if(cur?.seq!==st.seq)return;
    // 取消响应可能晚于终态轮询；保留最新结果和解锁状态。
    lc.cwState.set(id,{...cur,error:'取消失败：'+(err&&err.message?err.message:'网络错误')});
  }
  render();
}

// cloudWatchBlockBody 渲染按需查询结果。
// 默认只回答“问题原因”和“问题位置”；来源状态、时间线和结构化证据仍保留，
// 但全部放进一个收起的详情块，避免点击一次就把原始排障信息铺满页面。
function cloudWatchBlockBody(id){
  const st=lc.cwState.get(id);
  if(!st)return '';
  const parts=[];
  if(st.loading)parts.push(`<div class="lc-sub">异步任务正在查询 CloudWatch… <button type="button" class="lc-jump" data-lc-cw-cancel="${esc(id)}">取消</button></div>`);
  if(st.error)parts.push(`<div class="lc-cw-err">${esc(st.error)}</div>`);
  const res=st.result;
  const sourceResult=res&&(res.source_status||res.sources);
  const sources=Array.isArray(sourceResult)?sourceResult:[];
  if(res){
    // 排队、刚启动和提前取消时 source_status 可以是 null；任务状态不能依赖来源数组。
    parts.push(`<div class="lc-sub lc-cw-task-status">任务状态：${esc(CW_TASK_STATUS_LABEL[res.status]||'状态未知')}</div>`);
    if(id===STANDALONE_INVESTIGATION){
      const gaps=sources.filter(s=>['disabled','unavailable','access_denied','throttled','timeout','invalid'].includes(s.status));
      if(gaps.length)parts.push('<div class="lc-cw-err" role="status">来源受限：'+gaps.map(s=>esc(s.source||s.log_group||'未知来源')+'：'+esc(CW_STATUS_LABEL[s.status])).join('；')+'。缺少的证据不能用于排除故障；可展开详情查看原因。</div>');
    }
    if(!Array.isArray(sourceResult))parts.push('<div class="lc-sub">尚未取得来源结果；不代表请求没有发生，也不能据此确定责任方。</div>');
    const observability=res.observability?.schema_version==='observability.v1'?res.observability:null;
    const listedRow=(lc.rows||[]).find(x=>String(x.id)===String(id))||{};
    const historical=id!==STANDALONE_INVESTIGATION&&st.resultRows&&!st.resultRows.has(listedRow);
    const sharedSummary=historical?null:observability?.summary;
    // The inline row already went through the evidence version and strength checks.
    // Standalone investigations can have a single returned row without a list row.
    const refreshedRows=Array.isArray(res.requests)?res.requests:[];
    const legacy=refreshedRows.find(x=>String(x.id)===String(listedRow.id)&&x.request_id===listedRow.request_id);
    const row=id===STANDALONE_INVESTIGATION&&refreshedRows.length===1?refreshedRows[0]:
      (historical||listedRow.diagnosis||listedRow.fault_evidence?listedRow:legacy||listedRow);
    const summary=historical?{}:res.summary||{};
    let location=CW_FAULT_LOCATION_LABEL[summary.classification]||'';
    // application_reached/business_completed 只说明“请求到了应用/有消费记录”，
    // 不是责任归因；若该行已有明确 fault，优先用行级事实，避免把高首字延迟
    // 的上游问题误显示成“平台应用链路”。
    if(row.fault&&row.fault!=='unknown'&&
      (!location||['inconclusive','application_reached','business_completed'].includes(summary.classification))){
      location=CW_ROW_FAULT_LOCATION[row.fault]||location;
    }
    if(row.fault==='unknown'&&['inconclusive','application_reached','business_completed'].includes(summary.classification)){
      location='待判（请求已到达平台，但缺少责任证据）';
    }
    if(!location&&row.fault)location=CW_ROW_FAULT_LOCATION[row.fault]||'待判';
    if(!location)location='暂无法确定（证据不足）';
    if(sharedSummary?.fault_class==='unknown'&&
      (!summary.classification||['inconclusive','application_reached','business_completed'].includes(summary.classification))){
      location='待判（已记录错误或异常，责任尚不明确）';
    }
    if(sharedSummary&&(sharedSummary.candidate||sharedSummary.evidence_level==='unavailable'))location='暂无法确定（证据不足，候选不作为定责依据）';
    // 对上游/平台结论补出具体渠道或域名，方便直接定位到责任对象。
    const target=row.channel_name||row.upstream_domain||'';
    if(target&&(/上游渠道|平台应用链路/.test(location)))location+=`（${target}）`;
    const genericSummary=['inconclusive','application_reached','business_completed'].includes(summary.classification);
    const diagnosis=row.diagnosis||summary.diagnosis||sharedSummary?.diagnosis;
    const rowReason=row.fault_reason?String(rowFaultReason(row,diagnosis,row.fault_reason)).trim():'';
    const verdict=rowDiagnosticDisplay(row,diagnosis);
    if(verdict.responsibility)location=verdict.responsibility+(diagnosis?.error_layer?' · 错误产生层：'+diagnosis.error_layer:'');
    const rowCause=(diagnosis||row.fault_evidence)?verdict.reason:'';
    const cause=String(rowCause||sharedSummary?.conclusion||((genericSummary&&rowReason)?rowReason:(summary.conclusion||rowReason||'暂无法确定：当前证据不足以判断错误原因'))).trim();
    const evidenceLevel=sharedSummary?.evidence_level||summary.evidence_level;
    const confidence=sharedSummary?sharedEvidenceLabel(sharedSummary):(CW_LINKAGE_LABEL[evidenceLevel]||evidenceLevel||'待核验');
    const impact=summary.customer_impact==='single_request'?'单个请求':
      summary.customer_impact==='multiple_candidates'?'多个候选请求':'当前请求范围';
    parts.push(`<div class="lc-cw-summary lc-cw-diagnosis">`+
      `<div class="lc-cw-diagnosis-title">排障结论</div>`+
      `<div class="lc-cw-diagnosis-grid">`+
      `<div><span>问题原因</span><b>${esc(cause)}</b></div>`+
      `<div><span>问题位置</span><b>${esc(location)}</b></div>`+
      `</div>`+
      `${rowReason&&rowReason!==cause?`<div class="lc-cw-diagnosis-note">本条记录判据：${esc(rowReason)}</div>`:''}`+
      `<div class="lc-sub">${esc([verdict.state,verdict.level&&'统一证据等级：'+verdict.level,'关联证据：'+confidence,'影响：'+impact].filter(Boolean).join(' · '))}</div>`+
      (diagnosis?`<div class="lc-cw-diagnosis-note">处理建议：${esc(diagnosis.action)}<br>判定依据：${esc(diagnosis.basis)}</div>`:'')+
      (diagnosis||verdict.missing.length?`<div class="lc-cw-diagnosis-note">${esc(verdict.missing.map(([label,value])=>label+'：'+value).join('；')||'当前规则所需字段已记录')}</div>`:'')+
      `</div>`);
    if(observability){
      const from=Date.parse(observability.from),to=Date.parse(observability.to),
        events=Array.isArray(observability.events)?observability.events:[];
      const window=Number.isFinite(from)&&Number.isFinite(to)
        ?`${fullTime(from/1000)} ～ ${fullTime(to/1000)}（北京时间，左闭右开）`:'时间窗口不可用';
      parts.push(`<div class="lc-sub" title="${esc(observability.from)} ～ ${esc(observability.to)}">实际窗口：${esc(window)}；脱敏证据事件 ${nfmt(events.length)} 条（不是独立请求数）。</div>`);
      parts.push('<div class="lc-sub">FRT 只代表首个 data: 事件延迟；严格 TTFT 和客户端最终交付尚无直接观察点，不能由 FRT、HTTP 200 或扣费推定。</div>');
    }
    if(res.candidate_truncated)parts.push('<div class="lc-cw-err">业务候选已达到安全上限，以上结论可能不完整，请缩小时间或筛选条件后重查。</div>');
    if(res.audit_recorded===false)parts.push('<div class="lc-cw-err">本次审计记录不完整；结果可供参考，但不要作为最终定责依据。</div>');

    const technical=[];
    if(historical){
      const past=res.request_diagnoses?.find(x=>x.ref&&x.ref===listedRow.diagnostic_ref)||legacy||{};
      const prior=rowDiagnosticDisplay(past,past.diagnosis||res.summary?.diagnosis);
      const text=[prior.reason||res.summary?.conclusion,prior.responsibility,prior.level].filter(Boolean).join(' · ');
      if(text)technical.push(`<div class="lc-sub">任务当时的结论：${esc(text)}</div>`);
    }
    const scope=res.scope||{};
    const win=scope.from_utc&&scope.to_utc
      ? `查询窗口 ${esc(fullTime(Date.parse(scope.from_utc)/1000))} ～ ${esc(fullTime(Date.parse(scope.to_utc)/1000))}`
      : ((res.from_unix&&res.to_unix)?`查询窗口 ${esc(fullTime(res.from_unix))} ～ ${esc(fullTime(res.to_unix))}`:'');
    const sens=res.sensitive_diagnostics_read?'已查询客户网络诊断（仅脱敏摘要）':'未读取客户网络诊断日志';
    const cost=res.cost||{};
    const costText=`AWS 查询 ${nfmt(cost.queries)} 次 · Logs Insights 扫描 ${nfmt(cost.bytes_scanned)} 字节`;
    technical.push(`<div class="lc-sub">任务 ${esc(res.investigation_id||'—')} · ${esc(CW_TASK_STATUS_LABEL[res.status]||res.status||'—')}；${win}${win?'；':''}${esc(sens)}；${esc(costText)}${cost.cache_hit?'；命中短缓存':''}</div>`);
    const sharedEvents=Array.isArray(observability?.events)?observability.events:[];
    const sourceRows=sources.map(s=>{
      const label=CW_STATUS_LABEL[s.status]||s.status||'未知';
      const link=observability?sharedSourceEvidenceLabel(sharedEvents,s.source):(CW_LINKAGE_LABEL[s.linkage]||s.linkage||'');
      const extra=[];
      if(s.status==='found')extra.push(`命中 ${s.events} 条`);
      if(s.parse_failed>0)extra.push(`解析失败 ${s.parse_failed} 条`);
      if(s.truncated)extra.push('结果已截断');
      if(s.partial)extra.push('部分查询失败/未完成');
      if(observability){
        const quality=(observability.source_quality||[]).find(q=>q.source_id===s.source);
        extra.push(quality?.query_complete===true?'本次查询已完成':quality?.query_complete===false?'本次查询未完成':'本次查询完整性未知');
        extra.push(quality?.coverage_complete===true?'持续采集覆盖完整':quality?.coverage_complete===false?'持续采集覆盖不完整':'持续采集覆盖未知');
        if(quality?.parse_failures==null)extra.push('解析失败数未知');
        if(quality?.quality_metadata_complete!==true)extra.push('来源质量信息仍有缺项');
      }
      return `<div class="lc-kv"><span>${esc(s.log_group||s.source)}${s.sensitive?'（敏感）':''}</span>`+
        `<b class="cw-${esc(s.status)}">${esc(label)}${link?' · '+esc(link):''}${extra.length?' · '+esc(extra.join('、')):''}</b></div>`;
    }).join('');
    technical.push(`<div class="lc-kvs">${sourceRows}</div>`);
    sources.forEach(s=>{
      if(s.note)technical.push(`<div class="lc-sub">${esc(s.log_group||s.source)}：${esc(s.note)}</div>`);
    });
    if(observability&&sharedEvents.length){
      const legacyTimeline=Array.isArray(res.timeline)?res.timeline:[];
      const timeline=sharedEvents.slice().sort((a,b)=>(Date.parse(a.occurred_at)||0)-(Date.parse(b.occurred_at)||0)||String(a.event_id).localeCompare(String(b.event_id)));
      technical.push('<div class="lc-raw-head"><span>统一生命周期时间线（北京时间）</span></div>');
      technical.push('<div class="lc-cw-timeline">'+timeline.map(e=>{
        const original=legacyTimeline.find(x=>x.evidence_ref===e.evidence_ref&&x.source===e.source);
        const occurred=Date.parse(e.occurred_at),time=Number.isFinite(occurred)?fullTime(occurred/1000):'时间未知';
        const frt=typeof e.frt_ms==='number'&&Number.isFinite(e.frt_ms)&&e.frt_ms>=0?` · FRT ${nfmt(e.frt_ms)}ms（非 TTFT）`:'';
        return `<div class="lc-cw-event"><time title="${esc(e.occurred_at)}">${esc(time)}</time><b>${esc(original?.node||e.source)}</b><span>${esc(original?.fact||'已读取脱敏事件，未验证协议终态')}${esc(frt)}</span><small>${esc(sharedEvidenceLabel(e))}${e.complete?' · 来源查询完整':' · 来源查询可能不完整'}</small></div>`;
      }).join('')+'</div>');
    }else if(!observability&&Array.isArray(res.timeline)&&res.timeline.length){
      technical.push('<div class="lc-raw-head"><span>统一生命周期时间线</span></div>');
      technical.push('<div class="lc-cw-timeline">'+res.timeline.map(x=>`<div class="lc-cw-event"><time>${esc(new Date((+x.event_ms||0)).toLocaleString('zh-CN',{hour12:false,timeZone:'Asia/Shanghai'}))}</time><b>${esc(x.node||x.source)}</b><span>${esc(x.fact||'—')}</span><small>${esc(CW_LINKAGE_LABEL[x.evidence_level]||x.evidence_level||'—')}${x.complete?' · 完整':' · 可能不完整'}</small></div>`).join('')+'</div>');
    }
    if(Array.isArray(res.evidence)&&res.evidence.length){
      technical.push('<details class="lc-cw-evidence"><summary>查看结构化脱敏证据</summary>'+res.evidence.map(group=>`<div class="lc-sub">${esc(group.source)} · ${nfmt((group.evidence||[]).length)} 条</div>`+(group.evidence||[]).map(e=>{
        const fields=[e.summary,e.route,e.status!=null?'HTTP '+e.status:'',e.category,e.country,e.asn?'ASN '+e.asn:'',e.user_agent_family,e.tls_version,e.request_ms!=null?'耗时 '+e.request_ms+'ms':''].filter(Boolean);
        return `<div class="lc-cw-proof"><b>${esc(fields.join(' · ')||e.kind||'证据')}</b><small>证据引用 ${esc(e.event_ref||'—')}</small></div>`;
      }).join('')).join('')+'</details>');
    }
    (res.blind_spots||res.caveats||[]).forEach(x=>technical.push(`<div class="lc-sub">${esc(lcPreRouteNote(x))}</div>`));
    parts.push(`<details class="lc-cw-technical"><summary>${historical?'查看历史任务与当时证据':'查看证据与查询详情'}</summary>${technical.join('')}</details>`);
  }
  return parts.join('');
}

function render(){
  return updateView(renderContent);
}
// Error/status banners are outside the table and can change its vertical
// position before render() runs. Include those mutations in the same contract.
function updateView(update){
  if(window.MonitorView)return window.MonitorView.preserve($('tab-logchain'),update);
  return update();
}
function renderContent(){
  renderStandaloneInvestigation();
  const body=$('lcTableBody');
  if(!body)return;

  const rows=lc.rows;
  const errs=rows.filter(r=>r.type===5).length;
  const anoms=rows.filter(r=>(r.anomaly_tags||[]).length>0).length;

  // 计数按当前范围说人话。err_anom 混排两类，给出各自条数；
  // 筛定单一类时占比无意义，直接报条数。
  const counter=$('lcCounter');
  const more=lc.hasMore?'（还有更多）':'';
  const LABEL={error:'错误',stream:'流故障',response_failed:'流内失败',response_incomplete:'响应未完成',refusal:'模型拒绝',client_gone:'等待后连接断开（日志零输出）',billing:'消费异常',anomaly_all:'异常'};
  if(counter){
    if(!rows.length)counter.textContent='';
    else{
      // 请求数与日志条数都要给：一个请求重试 3 次会写 3 条日志，
      // 只报条数会把影响面放大，只报请求数又看不出失败密度。
      const reqCount=groupRequests(rows).length;
      const reqText='<b>'+nfmt(reqCount)+'</b> 个用户请求 / <b>'+nfmt(rows.length)+'</b> 条日志';
      if(lc.scope==='err_anom')counter.innerHTML='本页 '+reqText+'：'+
        '<b class="lc-errnum">'+nfmt(errs)+'</b> 条错误、'+
        '<b style="color:var(--yellow)">'+nfmt(anoms)+'</b> 条异常'+more;
      else counter.innerHTML='本页 '+reqText+'（'+(LABEL[lc.scope]||'记录')+'）'+more;
      const a=lc.attribution;
      if(a&&a.total){
        const covered=a.evidence_covered||0;
        const missing=Number(a.evidence_missing==null?(a.total-covered):a.evidence_missing);
        const coveredRate=covered?`；已有证据内待判 <b>${Number(a.covered_unknown_rate_pct||0).toFixed(1)}%</b>`:'；尚无完整外部证据覆盖';
        const missingRate=covered||missing?`；入口/上游证据未覆盖 <b>${Number(a.evidence_missing_rate_pct==null?(missing*100/a.total):a.evidence_missing_rate_pct).toFixed(1)}%</b>`:'';
        counter.innerHTML+=`<div class="lc-sub lc-attribution-summary">归因已明确 ${nfmt(a.attributed||0)}/${nfmt(a.total)} 条；总体待判 <b>${Number(a.unknown_rate_pct||0).toFixed(1)}%</b>${coveredRate}${missingRate}</div>`;
      }
    }
  }

  if(!rows.length){
    body.innerHTML=`<tr><td colspan="8" class="lc-empty">${emptyText()}</td></tr>`;
  }else{
    // 顺序完全由后端 ORDER BY 决定（created_at 为首要键），前端不再排一遍：
    // 两处各排一次一旦口径不一致，翻页拼接就会出现看不懂的乱序。
    // 一行仍是一条日志，但按 Request ID 归入所属请求，组前加一行归属说明。
    // 顺序仍由后端 ORDER BY 决定，前端不重排。
    const groups=groupRequests(rows);
    body.innerHTML=groups.map(g=>
      requestGroupHTML(g)+g.rows.map(rowHTML).join('')
    ).join('');
  }

  const moreBtn=$('lcMore');
  if(moreBtn){
    moreBtn.hidden=!lc.hasMore;
    moreBtn.disabled=lc.loading;
    // 文案必须跟随排序方向：正序翻页取的是更"晚"的记录，
    // 固定写"更早"会与实际行为相反。
    moreBtn.textContent=lc.asc?'加载更晚的记录':'加载更早的记录';
  }

  renderRadius();
  renderBlindSpots();
  renderNotes();
  renderStatus('');
}

// Update only the same log row and request identity. A later retry with the
// same Request ID must not overwrite this row's diagnosis or expanded state.
function applyInvestigationDiagnoses(result,submittedRows){
  if(!result||!Array.isArray(lc.rows))return;
  const byID=new Map((result.requests||[]).map(r=>[String(r.id),r]));
  const byRef=new Map((result.request_diagnoses||[]).map(r=>[r.ref,r]));
  for(const r of lc.rows){
    if(submittedRows&&!submittedRows.has(r))continue;
    const legacy=byID.get(String(r.id));
    const newer=(r.diagnostic_ref&&byRef.get(r.diagnostic_ref))||(legacy?.request_id===r.request_id?legacy:null);
    if(!newer?.diagnosis)continue;
    if(r.diagnostic_version){
      const prior=String(r.diagnostic_version),next=String(newer.diagnostic_version||'');
      if(!/^\d{1,20}$/.test(next)||next.length<prior.length||next.length===prior.length&&next<prior)continue;
    }else if(r.diagnostic_saved_at&&(!newer.diagnostic_saved_at||newer.diagnostic_saved_at<r.diagnostic_saved_at))continue;
    if(r.diagnosis?.cause_known&&!newer.diagnosis.cause_known&&!newer.diagnostic_conflict)continue;
    const priorFields=r.diagnostic_facts?.fields;
    for(const key of ['diagnosis','fault_evidence','diagnostic_facts','fault','fault_reason','fault_confidence','fault_why','diagnostic_saved_at','diagnostic_version','diagnostic_conflict'])if(Object.hasOwn(newer,key))r[key]=newer[key];
    if(newer.protocol_facts){
      const id=r.protocol_facts?.upstream_request_id;
      r.protocol_facts={...newer.protocol_facts};
      if(id&&!r.protocol_facts.upstream_request_id&&!r.protocol_facts.conflict&&!r.diagnostic_conflict&&!r.fault_evidence?.conflict)r.protocol_facts.upstream_request_id=id;
    }
    // Versioned supplements omit raw identifiers. Keep only the IDs already
    // authorized for this exact list row, and never carry them across a conflict.
    if(byRef.has(r.diagnostic_ref)&&newer.diagnostic_facts&&priorFields&&!r.diagnostic_conflict&&!r.protocol_facts?.conflict&&!r.fault_evidence?.conflict){
      const fields={...r.diagnostic_facts.fields};
      for(const key of ['request_id','attempt_id','upstream_request_id','upstream_relay_request_id','model_provider_request_id']){
        if(!fields[key]&&priorFields[key])fields[key]=priorFields[key];
      }
      r.diagnostic_facts={...r.diagnostic_facts,fields};
    }
  }
}

// emptyText 查不到时的说明。
//
// ★ “查不到”绝不能只写成“没有记录” ★
// 它至少有五种互不相同的原因：条件确实无匹配、范围被收窄后没覆盖到、
// 刚发生的请求还没落库、辅助数据缺失导致部分维度不可用、以及前置拒绝压根不写 logs。
// 混成一句话时，人会把“我们没查到”读成“客户没遇到问题”。
//
// 这里只使用后端已经给出的信号（scope 回显、span_capped、各 *_error、时间范围），
// 不在前端凭空推断查询失败原因——那属于编造。
function emptyText(){
  const day=lc.date===cstToday()?'今天':lc.date;
  const filtered=!!(lc.filters.group||lc.filters.domain||lc.filters.channel_id||lc.filters.model||lc.filters.user_id||lc.filters.username||lc.filters.token_name||lc.filters.token_id||lc.filters.endpoint||lc.filters.stream||lc.filters.request_id||lc.filters.keyword);
  const what={
    error:'错误请求',
    stream:'流故障请求',
    response_failed:'流内失败请求',
    response_incomplete:'响应未完成请求',
    refusal:'模型拒绝请求',
    client_gone:'零输出且等待超过 3 秒后断连的请求',
    billing:'消费异常请求',
    anomaly_all:'异常请求',
    err_anom:'错误或异常请求'
  }[lc.scope]||'记录';
  const notes=[];
  // 实际生效范围来自后端回显，而不是控件上的值：跨度可能被收窄过。
  const echo=lc.scopeEcho||null;
  const rangeText=echo&&echo.from&&(echo.display_to||echo.to)
    ? `${echo.from} ～ ${echo.display_to||echo.to}（CST，含结束秒）`
    : `${lc.date} ${lc.fromTime} ～ ${rangeEnd()} ${lc.toTime}`;
  notes.push(`实际查询范围：${esc(rangeText)}。`);
  if(filtered)notes.push('当前有筛选条件，可点"重置"清掉后再看这段时间的全部问题。');
  // 跨度被收窄：这一格最容易造成"那几天没问题"的错误结论。
  if(echo&&echo.span_capped){
    const cap=echo.span_capped;
    notes.push(`<span class="lc-note-warn">查询跨度已从 ${nfmt(cap.requested_days)} 天收窄至 ${nfmt(cap.effective_days)} 天，`+
      `未覆盖到的时间段没有被查询。</span>`);
  }
  // 刚发生的请求可能还没落库：结束时间贴近当前时间时必须说明，
  // 否则客户刚报的问题会被判成"查不到，客户在瞎说"。
  if(rangeEnd()>=cstToday()&&lc.toTime>='23:00'){
    notes.push('若客户刚刚才报障，请求可能尚未写入日志，可稍后重查。');
  }
  // 辅助数据缺失：不是"没有问题"，而是"这次的部分信息不可用"。
  if(lc.enrichError)notes.push('<span class="lc-note-warn">渠道信息补全失败，按渠道或上游域名筛选的结果可能不完整。</span>');
  if(lc.correlationError)notes.push('上游错误证据关联暂不可用，这不代表上游没有报错。');
  if(lc.note)notes.push(esc(lc.note));
  if(lc.coverageComplete===false){
    notes.push(`<span class="lc-note-warn">${esc(lc.coverageNote||'正在采集：当前查询水位尚未到达所选范围右端；空结果不能证明没有问题')}</span>`);
  }
  // 查不到最容易被读成"没发生过"，而前置拒绝根本不写 logs。
  // 本页只有问题清单（没有"全部请求"档），所以任何范围下都该提示。
  notes.push('注意：这不代表没有客户遇到问题 —— 限流/无可用渠道这类前置拒绝不写日志，见下方说明。');
  return `<b>${esc(day)}没有查到${what}。</b>`+
    notes.map(n=>`<div class="lc-sub" style="margin-top:6px">${n}</div>`).join('');
}

// renderBlindSpots 能力边界提示。默认收起（自用系统，展开占地方不顺眼），
// 但**标题始终可见**——它的价值在于"你没主动去看时也知道它存在"。
// 展开状态记在 localStorage，不必每次点开。
//
// 用 <details> 而非自己写折叠：原生元素自带键盘可达性与 aria 语义。
// 这个功能最可能造成的实际损害是：客户说"我请求根本发不出去"，
// 你在这里查不到，于是判断他在瞎说。所以边界必须一直在眼前；
// 现在已有「问题预警」承接这类请求，展开后可直接跳转。
const BLIND_OPEN_KEY='nexusapi-monitor-logchain-blind-open';

// SHAPE_LABEL 形状取值的中文说明。取值与 logchain_radius.go 的常量一一对应，
// 那边加了取值这里必须同步，否则页面会显示原始英文枚举。
const SHAPE_LABEL={
  single_channel:'集中在单个渠道',
  single_customer:'集中在单个客户',
  single_domain:'集中在单个上游域名',
  single_model:'集中在单个模型',
  widespread:'分散，无明显集中',
  insufficient:'样本不足，不做判读'
};
const REASON_SHAPE_LABEL={
  small_sample:'记录较少，描述当前表现',
  dominant:'存在单一主要原因',
  dual:'两类原因共同主导',
  distributed:'原因分散，无明确主因'
};

// RADIUS_DIM 四个维度的表头。顺序即展示顺序：渠道和客户在前，
// 因为排障最常问的是"是这个渠道坏了，还是这个客户在做异常请求"。
const RADIUS_DIM=[
  ['by_channel','渠道','受影响客户数'],
  ['by_customer','客户','涉及渠道数'],
  ['by_domain','上游域名','受影响客户数'],
  ['by_model','模型','受影响客户数']
];

const RADIUS_FAULT_LABEL={upstream:'上游侧',ours:'平台侧',downstream:'客户侧',network:'网络/CDN',unknown:'待查'};
const RADIUS_REASON_LABEL={
  response_failed:'流内失败',protocol_failed:'流内失败',
  response_incomplete:'响应未完成',protocol_incomplete:'响应未完成',
  refusal:'模型拒绝',model_refusal:'模型拒绝',
  incomplete_output_limit:'正常输出上限'
};
const radiusReasonLabel=reason=>RADIUS_REASON_LABEL[String(reason??'').trim()]||String(reason??'');

function diagnosisContextHTML(){
  const d=lc.diagnosisContext;
  if(!d)return '';
  const stability=d.stability==null?'待核验':`${(+d.stability).toFixed(2)}%`;
  return `<section class="lc-radius-section"><h4>稳定性原范围</h4>`+
    `<p class="lc-radius-context">${esc(fullTime(d.from_ts))} 至 ${esc(fullTime(d.to_ts-1))} · `+
    `稳定性 <b>${esc(stability)}</b> · 请求 ${nfmt(d.requests)} · 问题 ${nfmt(d.problems)} `+
    `（异常 ${nfmt(d.anomaly)} / 错误 ${nfmt(d.failed)}）</p>`+
    `<small>这些数字来自跳转前的稳定性时间范围；下方原因分析只覆盖客户排障本次返回结果，二者不混算。</small></section>`;
}

function radiusReasonsHTML(br,focused){
  const summary=br.reasons||{},items=summary.items||[];
  if(!items.length)return '';
  let rows=items.map(it=>`<tr><td class="lc-radius-key">${esc(radiusReasonLabel(it.reason))}</td>`+
    `<td class="lc-radius-num">${nfmt(it.count)}</td><td class="lc-radius-num">${nfmt(it.customers)}</td>`+
    `<td class="lc-radius-num">${nfmt(it.channels)}</td></tr>`).join('');
  if(summary.other_items>0)rows+=`<tr class="lc-radius-other"><td class="lc-radius-key">其余 ${nfmt(summary.other_items)} 类</td>`+
    `<td class="lc-radius-num">${nfmt(summary.other_count)}</td><td class="lc-radius-num">—</td><td class="lc-radius-num">—</td></tr>`;
  const faults=(br.faults||[]).map(it=>`<span class="lc-radius-fault">${esc(it.fault.split('+').map(x=>RADIUS_FAULT_LABEL[x]||x).join(' / '))} <b>${nfmt(it.count)}</b></span>`).join('');
  return `<section class="lc-radius-section"><h4>${focused?'筛选结果主要原因':'当前页主要原因'}</h4>`+
    `<table class="lc-radius-table lc-radius-reasons"><thead><tr><th>原因</th><th>问题数</th><th>客户数</th><th>渠道数</th></tr></thead>`+
    `<tbody>${rows}</tbody></table>`+
    `<div class="lc-radius-faults"><b>责任方：</b>${faults||'待查'}`+
    `<small>汇总本页逐行判断；已明确原因、组合归属与待查分别保留，依据见详情。</small></div></section>`;
}

function renderRadius(){
  const el=$('lcRadius');
  if(!el)return;
  // 翻页后隐藏：分析只覆盖最后一页，表格是累积的，两者对不上。
  // 明确告知而不是静默留空——静默会让人以为这次没有计算。
  if(lc.radiusStale){
    el.hidden=false;
    el.innerHTML=`<div class="lc-radius-stale">已加载更多记录，单页分析与当前累积表格行数不一致，`+
      `故不展示。重新查询可再次分析。</div>`;
    return;
  }
  const br=lc.radius;
  const focused=br?.mode==='focused';
  if(!br||(focused?!br.reason_shape:!br.shape)){el.hidden=true;return}
  el.hidden=false;

  const dims=RADIUS_DIM.map(([key,dimName,spreadName])=>{
    const dim=br[key]||{};
    const items=dim.items;
    if(!items||!items.length)return '';
    let rows=items.map(it=>
      `<tr><td class="lc-radius-key">${esc(it.key)}</td>`+
      `<td class="lc-radius-num">${nfmt(it.count)}</td>`+
      `<td class="lc-radius-num">${nfmt(it.spread)}</td></tr>`
    ).join('');
    // 被截断的部分必须显式给出，否则这张表看起来就像"问题只涉及这 5 项"，
    // 而形状结论用的是全量（会说"分散在 12 个渠道"），两者对不上。
    // Spread 一列给"—"而不是数字：Spread 是去重计数，跨项相加会重复计数。
    if(dim.other_items>0){
      rows+=`<tr class="lc-radius-other"><td class="lc-radius-key">`+
        `其余 ${nfmt(dim.other_items)} 项</td>`+
        `<td class="lc-radius-num">${nfmt(dim.other_count)}</td>`+
        `<td class="lc-radius-num" title="去重计数不可跨项相加">—</td></tr>`;
    }
    return `<div class="lc-radius-dim">`+
      `<table class="lc-radius-table"><thead><tr>`+
      `<th>${esc(dimName)}</th><th>问题数</th><th>${esc(spreadName)}</th>`+
      `</tr></thead><tbody>${rows}</tbody></table></div>`;
  }).join('');

  const label=focused
    ? (REASON_SHAPE_LABEL[br.reason_shape]||br.reason_shape)
    : (SHAPE_LABEL[br.shape]||br.shape);
  const title=focused?'筛选结果原因':'影响面';
  const coverage=br.page_has_more?'仅当前页':'已返回全部';
  const why=focused?br.reason_why:br.shape_why;
  el.innerHTML=`<details class="lc-radius-details">`+
    `<summary class="lc-radius-head">${esc(title)}：<b>${esc(label)}</b>`+
    `<span class="lc-radius-sub">${esc(coverage)} ${nfmt(br.rows)} 条问题</span></summary>`+
    `${diagnosisContextHTML()}`+
    `<div class="lc-radius-why">${esc(why||'')}</div>`+
    `${radiusReasonsHTML(br,focused)}`+
    `<section class="lc-radius-section"><h4>${focused?'筛选结果涉及范围':'当前页影响范围'}</h4><div class="lc-radius-dims">${dims}</div>`+
    `${focused?'<small>这些维度仅说明筛选结果涉及谁，不参与主要原因判定。</small>':''}</section>`+
    `</details>`;
}

function lcPreRouteNote(value){
  const text=String(value??'');
  return document.body?.dataset?.center==='on'?text.replaceAll('问题预警','前置错误'):text
}
function renderBlindSpots(){
  const el=$('lcBlind');
  if(!el)return;
  if(!lc.blindSpots.length){el.hidden=true;return}
  el.hidden=false;
  let open=false;
  try{open=localStorage.getItem(BLIND_OPEN_KEY)==='1'}catch(e){}
  el.innerHTML=`<details class="lc-blind-details"${open?' open':''}>`+
    `<summary class="lc-blind-head">本页能力边界（${lc.blindSpots.length} 项）</summary>`+
    `<ul class="lc-blind-list">${lc.blindSpots.map(lcPreRouteNote).map(s=>`<li>${esc(s)}</li>`).join('')}</ul>`+
    `<div class="lc-blind-actions"><button type="button" id="lcOpenAlerts">${document.body?.dataset?.center==='on'?'前往前置错误':'前往问题预警'}</button></div>`+
    `</details>`;
  el.querySelector('#lcOpenAlerts')?.addEventListener('click',()=>{
    if(window.monitorNavigate)window.monitorNavigate('alerts');
  });
  el.querySelector('details')?.addEventListener('toggle',e=>{
    try{localStorage.setItem(BLIND_OPEN_KEY,e.target.open?'1':'0')}catch(err){}
  });
}

function renderNotes(){
  const el=$('lcNotes');
  if(!el)return;
  const notes=[];
  if(lc.coverageComplete===false){
    notes.push(`<span class="lc-note-warn">${esc(lc.coverageNote||'正在采集：当前查询水位尚未到达所选范围右端；以下结果可能不完整')}</span>`);
  }
  if(lc.note)notes.push(esc(lc.note));
  if(lc.enrichError)notes.push(`渠道信息补全失败（明细仍有效）：${esc(lc.enrichError)}`);
  if(lc.edgeEvidenceError)notes.push(`Nginx 入口证据补全失败（明细仍有效）：${esc(lc.edgeEvidenceError)}`);
  if(lc.correlationError)notes.push(`上游错误证据关联暂不可用（不代表没有上游错误）：${esc(lc.correlationError)}`);
  if(lc.evidenceMode==='pilot')notes.push('Nginx 请求证据处于 pilot：只核对关联覆盖率，尚不作为责任结论。');
  const ec=lc.evidenceCoverage;
  if(lc.evidenceMode==='verified'&&ec&&Number(ec.target_ts||0)>Number(ec.through_ts||0)+20*60){
    notes.push('Nginx 入口请求证据仍在补扫历史（当前只覆盖到 '+new Date(Number(ec.through_ts||0)*1000).toLocaleString('zh-CN',{hour12:false,timeZone:'Asia/Shanghai'})+'）；查不到证据不表示请求没有到达，补扫完成后再判断。');
  }
  // 后端可能收敛了范围（跨度截断/limit 上限），回显出来，避免以为筛选原样生效。
  // 结束时间必须显示成**包含式**：SQL 用的是排他上界，直接显示会变成
  // “选到 23:59 却写次日 00:00”，让人以为多查了一分钟。display_to 由后端给出，
  // 老响应没有该字段时回退到 to，不让提示整条消失。
  if(lc.scopeEcho&&lc.scopeEcho.from&&(lc.scopeEcho.display_to||lc.scopeEcho.to)){
    notes.push(`查询范围：${esc(lc.scopeEcho.from)} ～ ${esc(lc.scopeEcho.display_to||lc.scopeEcho.to)}（CST，含结束秒）`);
  }
  // 跨度被收窄。警告级：不说清的话，人会以为"这段时间里就这些"，
  // 据此得出"那几天没有请求"的错误结论。
  //
  // 原因可能有多条（跨度硬上限 + 关键词上限叠加），全部列出：
  // 只说最后一条会让人看到"31 天收窄到 3 天"，而他根本没要过 31 天。
  const cap=lc.scopeEcho&&lc.scopeEcho.span_capped;
  if(cap&&cap.requested_days>cap.effective_days){
    const why=(cap.reasons||[]).map(r=>esc(r)).join('；');
    let msg=`<span class="lc-note-warn">查询跨度已从 ${nfmt(cap.requested_days)} 天收窄至 `+
      `${nfmt(cap.effective_days)} 天。</span>`;
    if(why)msg+=`原因：${why}。`;
    msg+=`要查更早的记录，请缩小 to 端后分多次查询。`;
    notes.push(msg);
  }
  // 关键词把口径收窄到错误行（P2-02）。警告级：不说的话，人会以为
  // "消费行里没有匹配的"，而实际是压根没查那一部分。
  const kwScope=lc.scopeEcho&&lc.scopeEcho.keyword_scoped_to_errors;
  if(kwScope){
    notes.push(`<span class="lc-note-warn">关键词搜索已限定为错误行（type=5），`+
      `消费行未纳入本次搜索。</span>原因：${esc(kwScope.reason||'')}。`);
  }
  if(!notes.length){el.hidden=true;return}
  el.hidden=false;
  el.innerHTML=notes.map(n=>`<div>${n}</div>`).join('');
}

})();
