(function(){
'use strict';

const cm={
  inited:false,loaded:false,loadedAt:0,loading:false,refreshTimer:null,hours:24,days:7,custom:null,preset:'',report:null,abort:null,sort:'cost',
  economics:null,economicsError:'',economicsSeq:0,economicsHourly:new Map(),economicsHourlySeq:new Map(),
  costLedger:new Map(),costLedgerSeq:new Map(),costLedgerOpen:new Set(),
  navigationCostLedgerDomain:'',navigationCostSourceRef:'',
  pricingOps:new Map(),
  filters:{search:'',domain:'',group:'',status:'',site:''},
  expandedDomains:new Set(),collapsedGroups:new Set(),
  financeMode:'',financeDomain:null,financeGroups:[],financeChannels:[],financeChannel:null,upstreamDomain:null,upstreamConfig:null,upstreamFunds:null,
  removedAICodeWithKeyIDs:new Set()
};
const tokenEditors=new Map();
let tokenFinanceNotice=false;
let upstreamDiagnosticSeq=0,upstreamDiagnosticAbort=null;
let upstreamRecoverySeq=0,upstreamRecoveryAbort=null;
let upstreamRecoveryStatusSeq=0,upstreamRecoveryStatusAbort=null,upstreamRecoveryTimer=null,upstreamRecoveryData=null,upstreamRecoveryWatch=null;
const $=id=>document.getElementById(id);
const esc=s=>String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const zero=()=>({requests:0,tokens:0,cost_usd:0});
// 香港站渠道单独放在 hk_channels：两站渠道编号会重复，用量和消费也从不相加。
const hkOn=()=>!!cm.report?.hk;
const siteTag=site=>`<span class="site-tag${site==='hk'?' hk':''}">${site==='hk'?'香港站':'主站'}</span>`;
const domainSites=domain=>{const d=reportDomain(domain?.key)||domain||{};return {main:(d.vendors||[]).some(v=>(v.channels||[]).length),hk:(d.hk_channels||[]).length>0}};
const add=(a,b)=>{a.requests+=(+b?.requests||0);a.tokens+=(+b?.tokens||0);a.cost_usd+=(+b?.cost_usd||0);return a};
const nfmt=n=>(+n||0).toLocaleString('zh-CN');
const compact=n=>{n=+n||0;const a=Math.abs(n);for(const [d,u] of [[1e12,'T'],[1e9,'B'],[1e6,'M'],[1e3,'k']])if(a>=d)return (n/d>=100?(n/d).toFixed(0):(n/d).toFixed(1)).replace(/\.0$/,'')+u;return nfmt(n)};
const usd=n=>{n=+n||0;const digits=n===0||Math.abs(n)>=.01?2:4;return '$'+n.toLocaleString('en-US',{minimumFractionDigits:digits,maximumFractionDigits:digits})};
const metric=u=>cm.sort==='requests'?(+u?.requests||0):cm.sort==='tokens'?(+u?.tokens||0):(+u?.cost_usd||0);
const metricLabel=()=>cm.sort==='requests'?'请求数':cm.sort==='tokens'?'Tokens':'用户侧消费';
function upstreamDateTime(ts,options={}){
  if(!ts||Number(ts)<=0)return '—';
  const date=new Date(Number(ts)*1000);
  return Number.isFinite(date.getTime())?date.toLocaleString('zh-CN',{hour12:false,timeZone:'Asia/Shanghai',...options}):'未安排';
}
const dateTime=ts=>upstreamDateTime(ts);
const shortDateTime=ts=>upstreamDateTime(ts,{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'});
const cstDate=ts=>{const p=new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',year:'numeric',month:'2-digit',day:'2-digit'}).formatToParts(new Date(ts*1000));const v=t=>p.find(x=>x.type===t)?.value||'';return `${v('year')}-${v('month')}-${v('day')}`};
const cmPresetRange=(preset,now=Date.now())=>{
  const ts=Math.floor(now/1000),today=cstDate(ts);
  if(preset==='today')return {from:today,to:today};
  if(preset==='yesterday'){const day=cstDate(ts-86400);return {from:day,to:day}}
  const weekday=new Intl.DateTimeFormat('en-US',{timeZone:'Asia/Shanghai',weekday:'short'}).format(new Date(now));
  const sinceMonday=({Mon:0,Tue:1,Wed:2,Thu:3,Fri:4,Sat:5,Sun:6})[weekday]??0;
  return {from:cstDate(ts-sinceMonday*86400),to:today};
};

window.channelManagementActivate=function(){
  if(!cm.inited)init();
  const changed=applyNavigationContext();
  if(!cm.loaded||changed||Date.now()-cm.loadedAt>=30000)loadReport({quiet:cm.loaded&&!changed});
  scheduleReportRefresh();
};
window.channelManagementDeactivate=function(){if(cm.refreshTimer){clearTimeout(cm.refreshTimer);cm.refreshTimer=null}};
window.channelManagementOpen=function(context){window.monitorNavigate?.('channels',context||{})};
window.channelManagementOpenCostSource=function(domain,sourceRef){
  cm.navigationCostLedgerDomain=String(domain||'').trim().toLowerCase();
  cm.navigationCostSourceRef=String(sourceRef||'').trim();
  window.monitorNavigate?.('channels',{domain:cm.navigationCostLedgerDomain,cost_ledger:'1'});
};
function scheduleReportRefresh(){
  if(cm.refreshTimer)clearTimeout(cm.refreshTimer);
  if($('tab-channels')?.hidden)return;
  cm.refreshTimer=setTimeout(async()=>{
    cm.refreshTimer=null;
    // 编辑弹窗或计价台账打开时不在后台替换其依赖的报表，
    // 避免自动刷新打断人工配置和审批。
    if(!$('tab-channels')?.hidden&&!cm.financeMode&&!cm.upstreamDomain&&!cm.costLedgerOpen.size&&!cm.pricingOps.size&&!window.channelPricingObservations?.hasOpen())await loadReport({quiet:true});
    scheduleReportRefresh();
  },60000);
}
function applyNavigationContext(){
  const c=window.monitorNavigationContext?.()||{};let changed=false;
  if(!Object.keys(c).length){cm.navigationCostLedgerDomain='';cm.navigationCostSourceRef='';return false}
  if(c.from&&c.to){if(!cm.custom||cm.custom.from!==c.from||cm.custom.to!==c.to||cm.hours){cm.custom={from:c.from,to:c.to};cm.hours=0;cm.preset='custom';changed=true}}
  else if(+c.hours>0&&cm.hours!==+c.hours){cm.hours=+c.hours;cm.custom=null;cm.preset='';changed=true}
  else if(+c.days>0&&(cm.days!==+c.days||cm.hours)){cm.days=+c.days;cm.hours=0;cm.custom=null;cm.preset='';changed=true}
  const search=c.channel?String(c.channel):(c.domain||'');
  if(cm.filters.search!==search){cm.filters.search=search;changed=true}
  for(const [key,value] of Object.entries({domain:'',group:c.group||'',status:'',site:''}))if(cm.filters[key]!==value){cm.filters[key]=value;changed=true}
  const ledgerDomain=String(c.cost_ledger)==='1'?String(c.domain||'').trim().toLowerCase():'';
  if(cm.navigationCostLedgerDomain!==ledgerDomain){cm.navigationCostLedgerDomain=ledgerDomain;changed=true}
  if(!ledgerDomain)cm.navigationCostSourceRef='';
  if($('cmSearch'))$('cmSearch').value=search;
  if($('cmSite'))$('cmSite').value='';
  syncRange();return changed;
}

function init(){
  cm.inited=true;
  document.querySelectorAll('[data-cm-hours]').forEach(btn=>btn.addEventListener('click',()=>{
    cm.hours=+btn.dataset.cmHours;cm.custom=null;cm.preset='';syncRange();loadReport();
  }));
  document.querySelectorAll('[data-cm-days]').forEach(btn=>btn.addEventListener('click',()=>{
    cm.days=+btn.dataset.cmDays;cm.hours=0;cm.custom=null;cm.preset='';syncRange();loadReport();
  }));
  document.querySelectorAll('[data-cm-preset]').forEach(btn=>btn.addEventListener('click',()=>{
    cm.hours=0;cm.preset=btn.dataset.cmPreset;cm.custom=cmPresetRange(cm.preset);syncRange();loadReport();
  }));
  $('cmCustomToggle')?.addEventListener('click',()=>{
    $('cmCustomRange')?.classList.toggle('show');
    $('cmCustomToggle')?.classList.toggle('active',$('cmCustomRange')?.classList.contains('show'));
  });
  $('cmCustomApply')?.addEventListener('click',()=>{
    const from=$('cmCustomFrom').value,to=$('cmCustomTo').value;
    if(!from||!to||from>to){showError('请选择有效的开始和结束日期。');return}
    cm.hours=0;cm.custom={from,to};cm.preset='custom';syncRange();loadReport();
  });
  ['cmDomain','cmGroup','cmStatus','cmSite'].forEach(id=>$(id)?.addEventListener('change',()=>{
    const key={cmDomain:'domain',cmGroup:'group',cmStatus:'status',cmSite:'site'}[id];
    cm.filters[key]=$(id).value;render();
  }));
  $('cmSearch')?.addEventListener('input',()=>{cm.filters.search=$('cmSearch').value.trim().toLowerCase();render()});
  $('cmReset')?.addEventListener('click',()=>{
    cm.filters={search:'',domain:'',group:'',status:'',site:''};
    if($('cmSearch'))$('cmSearch').value='';
    ['cmDomain','cmGroup','cmStatus','cmSite'].forEach(id=>{if($(id))$(id).value=''});
    render();
  });
  $('cmRefresh')?.addEventListener('click',()=>loadReport());
  $('cmSummary')?.addEventListener('click',event=>{
    const attention=event.target.closest('[data-cm-attention]');
    if(attention){focusDomainCard(attention.dataset.cmAttention);return}
    navigateDataStatus(event);
  });
  document.querySelectorAll('[data-cm-sort]').forEach(btn=>btn.addEventListener('click',()=>{
    cm.sort=btn.dataset.cmSort;
    document.querySelectorAll('[data-cm-sort]').forEach(x=>x.classList.toggle('active',x===btn));
    render();
  }));
  $('cmBody')?.addEventListener('click',event=>{
    const pricing=event.target.closest('[data-cm-pricing-toggle],[data-cm-pricing-refresh]');
    if(pricing){event.stopPropagation();const domain=reportDomain(pricing.dataset.cmPricingToggle||pricing.dataset.cmPricingRefresh);if(domain&&cm.report?.finance?.can_edit)window.channelPricingObservations?.[pricing.hasAttribute('data-cm-pricing-refresh')?'load':'toggle'](domain,render);return}
    const ledger=event.target.closest('[data-cm-cost-ledger]');
    if(ledger){event.stopPropagation();toggleCostLedger(ledger.dataset.cmCostLedger);return}
    const ownership=event.target.closest('[data-cm-cost-ownership]');
    if(ownership){event.stopPropagation();inspectCostOwnership(ownership.dataset.cmCostOwnership);return}
    const binding=event.target.closest('[data-cm-cost-binding]');
    if(binding){event.stopPropagation();saveCostBinding(binding.dataset.cmCostBinding,+binding.dataset.sourceIndex);return}
    const historyBinding=event.target.closest('[data-cm-cost-history-binding]');
    if(historyBinding){event.stopPropagation();saveHistoricalCostBinding(historyBinding.dataset.cmCostHistoryBinding,+historyBinding.dataset.sourceIndex);return}
    const decision=event.target.closest('[data-cm-proposal-action]');
    if(decision){event.stopPropagation();decidePricingProposal(decision.dataset.cmLedgerDomain,+decision.dataset.proposalIndex,decision.dataset.cmProposalAction);return}
    const cancelActivation=event.target.closest('[data-cm-activation-cancel]');
    if(cancelActivation){event.stopPropagation();cancelPricingActivation(cancelActivation.dataset.cmLedgerDomain,+cancelActivation.dataset.proposalIndex);return}
    const finance=event.target.closest('[data-cm-finance]');
    if(finance){event.stopPropagation();openFinance(finance.dataset.cmFinance);return}
    const upstream=event.target.closest('[data-cm-upstream]');
    if(upstream){event.stopPropagation();openUpstream(upstream.dataset.cmUpstream);return}
	const retirement=event.target.closest('[data-cm-retiring]');
	if(retirement){event.stopPropagation();setDomainRetiring(retirement.dataset.cmRetiring,retirement);return}
    const domain=event.target.closest('[data-cm-domain-toggle]');
    if(domain){
      const key=domain.dataset.cmDomainToggle;toggleSet(cm.expandedDomains,key);render();
      if(cm.expandedDomains.has(key))loadEconomicsDomain(key);
      return
    }
    const group=event.target.closest('[data-cm-group-toggle]');
    if(group){toggleSet(cm.collapsedGroups,group.dataset.cmGroupToggle);render()}
  });
  $('cmBody')?.addEventListener('change',event=>{
    const historyMode=event.target.closest('[data-cost-history-mode]');
    if(historyMode){updateCostHistoryMode(historyMode);return}
    const mode=event.target.closest('[data-cost-mode]');if(!mode)return;
    const channel=mode.closest('.cm-cost-source')?.querySelector('[data-cost-channel]');if(!channel)return;
    channel.disabled=mode.value!=='allocated';
    if(channel.disabled)channel.value='0';
  });
  $('cmBody')?.addEventListener('keydown',event=>{
    if(event.key!=='Enter'&&event.key!==' ')return;
    if(event.target.closest('[data-cm-finance],[data-cm-upstream],[data-cm-retiring]'))return;
    const target=event.target.closest('[data-cm-domain-toggle],[data-cm-group-toggle]');
    if(target){event.preventDefault();target.click()}
  });
  $('cmFinanceClose')?.addEventListener('click',closeFinance);
  $('cmFinanceCancel')?.addEventListener('click',closeFinance);
  $('cmFinanceMask')?.addEventListener('click',closeFinance);
  $('cmFinanceSave')?.addEventListener('click',saveFinance);
  $('cmFinanceDomainChannelRows')?.addEventListener('click',event=>{
    const open=event.target.closest('[data-cm-token-open]');
    if(open){const panel=open.closest('.cm-finance-domain-channel')?.querySelector('[data-cm-token-panel]');if(panel){panel.hidden=!panel.hidden;open.setAttribute('aria-expanded',String(!panel.hidden));if(!panel.hidden&&!tokenEditors.has(panel))tokenEditorAction(panel,'load')}return}
    const action=event.target.closest('[data-cm-token-action]');
    if(action&&!action.disabled)tokenEditorAction(action.closest('[data-cm-token-panel]'),action.dataset.cmTokenAction);
  });
  $('cmFinanceSyncGroups')?.addEventListener('click',syncWebsiteGroups);
  $('cmSiteFinanceOpen')?.addEventListener('click',openSiteFinance);
  ['cmFinanceFX','cmFinanceSitePaid','cmFinanceSiteCredit','cmFinanceUpPaid','cmFinanceUpCredit'].forEach(id=>$(id)?.addEventListener('input',refreshFinancePreview));
  $('cmFinanceGroupRows')?.addEventListener('input',event=>{if(event.target.matches('[data-cm-finance-input]'))refreshFinancePreview()});
  $('cmFinanceGroupRows')?.addEventListener('change',event=>{if(event.target.matches('[data-cm-finance-business]'))refreshFinancePreview()});
  $('cmUpstreamClose')?.addEventListener('click',closeUpstream);
  $('cmUpstreamCancel')?.addEventListener('click',closeUpstream);
  $('cmUpstreamMask')?.addEventListener('click',closeUpstream);
  $('cmUpstreamProvider')?.addEventListener('change',syncUpstreamFields);
  $('cmUpstreamAuthMode')?.addEventListener('change',syncUpstreamFields);
  $('cmUpstreamAddAPIKey')?.addEventListener('click',()=>addAICodeWithKeyInput());
  $('cmUpstreamAPIKeyList')?.addEventListener('click',event=>{
    const button=event.target.closest('[data-remove-api-key]');if(!button)return;
    const row=button.closest('.cm-upstream-key-row');if(row?.dataset.slotId)cm.removedAICodeWithKeyIDs.add(row.dataset.slotId);
    row?.remove();refreshAICodeWithKeyRows();
  });
  $('cmUpstreamSave')?.addEventListener('click',saveUpstream);
  $('cmUpstreamDetect')?.addEventListener('click',diagnoseUpstream);
  $('cmUpstreamBaseURL')?.addEventListener('input',resetUpstreamDiagnostic);
  $('cmDomainAlias')?.addEventListener('click',event=>{
    const remove=event.target.closest('[data-cm-alias-remove]');
    if(remove){saveDomainAlias(remove.dataset.cmAliasRemove,'',remove);return}
    const save=event.target.closest('[data-cm-alias-save]');
    if(!save||!cm.upstreamDomain)return;
    const alias=cm.upstreamDomain.domain,target=$('cmDomainAliasTarget')?.value||'';
    if(!target)return;
    if(!window.confirm(`确认把 ${alias} 归并到 ${target}？\n之后该地址渠道的用量按 ${target} 的上游账单核对成本；只影响 Monitor 统计，可随时取消归并。`))return;
    saveDomainAlias(alias,target,save);
  });
  $('cmDomainAlias')?.addEventListener('change',event=>{
    if(event.target.id!=='cmDomainAliasTarget')return;
    const save=$('cmDomainAlias').querySelector('[data-cm-alias-save]');
    if(save)save.disabled=!event.target.value;
  });
  $('cmUpstreamProvider')?.addEventListener('change',resetUpstreamDiagnostic);
  $('cmUpstreamSync')?.addEventListener('click',syncUpstreamNow);
  $('cmUpstreamUsageSync')?.addEventListener('click',syncUpstreamUsageNow);
  $('cmUpstreamRecovery')?.addEventListener('click',event=>{
    const button=event.target.closest('button');if(!button||button.disabled)return;
    if(button.id==='cmUpstreamRecoveryRefresh')loadUpstreamRecoveryStatus();
    else if(button.dataset.recoveryTask)recoverUpstreamTask(button.dataset.recoveryTask);
  });
  $('cmUpstreamFundsSync')?.addEventListener('click',syncUpstreamFundsNow);
  document.addEventListener('keydown',event=>{if(event.key==='Escape'){if(cm.upstreamDomain)closeUpstream();else if(cm.financeMode)closeFinance()}});
  window.addEventListener('monitor:navigate',event=>{if(event.detail?.tab==='channels'&&applyNavigationContext())loadReport()});
}

function toggleSet(set,key){if(set.has(key))set.delete(key);else set.add(key)}
function syncRange(){
  document.querySelectorAll('[data-cm-hours]').forEach(btn=>btn.classList.toggle('active',!cm.custom&&+btn.dataset.cmHours===cm.hours));
  document.querySelectorAll('[data-cm-days]').forEach(btn=>btn.classList.toggle('active',!cm.custom&&!cm.hours&&+btn.dataset.cmDays===cm.days));
  document.querySelectorAll('[data-cm-preset]').forEach(btn=>btn.classList.toggle('active',btn.dataset.cmPreset===cm.preset));
  $('cmCustomToggle')?.classList.toggle('active',cm.preset==='custom');
  $('cmCustomRange')?.classList.toggle('show',cm.preset==='custom');
}
function queryString(){
  const q=new URLSearchParams();
  if(cm.custom){q.set('from',cm.custom.from);q.set('to',cm.custom.to)}
  else if(cm.hours){q.set('hours',String(cm.hours))}
  else q.set('days',String(cm.days));
  return q.toString();
}
window.channelManagementQuery=queryString;
function navigateDataStatus(event){
  if(!event.target.closest('.cm-data-note a')||event.ctrlKey||event.metaKey||event.shiftKey||event.altKey||event.button>0)return;
  if(window.monitorNavigate){event.preventDefault();window.monitorNavigate('sync')}
}
function loading(){
  if($('cmSummary'))$('cmSummary').innerHTML='';
  $('cmSummary')?.setAttribute('aria-busy','true');
  if($('cmBody'))$('cmBody').innerHTML='<div class="cm-loading"><i></i><span>正在读取本地渠道用量汇总…</span></div>';
}
function showError(message){
  if($('cmSummary')){$('cmSummary').innerHTML='';$('cmSummary').removeAttribute('aria-busy')}
  if($('cmBody'))$('cmBody').innerHTML=`<div class="cm-empty"><b>渠道数据暂时无法读取</b><p>${esc(message||'请稍后重试。')}</p></div>`;
}
async function loadReport({quiet=false}={}){
  if(quiet&&cm.loading)return;
  window.channelPricingObservations?.reset();
  if(cm.abort)cm.abort.abort();
  cm.abort=new AbortController();const controller=cm.abort,signal=controller.signal,seq=++cm.economicsSeq;cm.loading=true;
  if(!quiet){cm.report=null;cm.loaded=false;cm.economics=null;cm.economicsError='';cm.economicsHourly.clear();cm.economicsHourlySeq.clear();cm.costLedger.clear();cm.costLedgerSeq.clear();loading()}
  const query=queryString();
  try{
    const res=await fetch('/channels/report?'+query,{cache:'no-store',headers:{Accept:'application/json'},signal});
    if(seq!==cm.economicsSeq)return;
    if(res.status===401){location.href='/login';return}
    const data=await res.json();
    if(seq!==cm.economicsSeq)return;
    if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);
    if(data.enabled===false){showError('渠道用量依赖稳定性本地小时汇总，当前功能未启用。');return}
    cm.report=data;cm.loaded=true;cm.loadedAt=Date.now();populateFilters();prepareCostLedgerNavigation();render();
    if(!quiet)for(const key of cm.costLedgerOpen)loadCostLedger(key);
    // 精确成本是独立的影子读模型。先交付原有渠道页，再加载经济账；
    // 新接口关闭、超时或迁移中都不得破坏原有功能。
    try{
      const economicsRes=await fetch('/channels/economics?'+query,{cache:'no-store',headers:{Accept:'application/json'},signal});
      if(seq!==cm.economicsSeq)return;
      if(economicsRes.status===401){location.href='/login';return}
      const economicsData=await economicsRes.json();
      if(!economicsRes.ok)throw new Error(economicsData.error||`HTTP ${economicsRes.status}`);
      if(seq!==cm.economicsSeq)return;
      cm.economics=economicsData?.enabled?economicsData:null;cm.economicsError='';render();
      for(const key of cm.expandedDomains)loadEconomicsDomain(key);
    }catch(error){
      if(error.name==='AbortError'||seq!==cm.economicsSeq)return;
      cm.economics=null;cm.economicsError=error.message||'精确成本读模型暂不可用';render();
    }
  }catch(error){if(error.name!=='AbortError'&&seq===cm.economicsSeq){cm.report=null;cm.loaded=false;showError(error.message)}}
  finally{if(cm.abort===controller)cm.abort=null;if(seq===cm.economicsSeq)cm.loading=false}
}

function setOptions(id,items,current,placeholder){
  const el=$(id);if(!el)return;
  el.innerHTML=`<option value="">${esc(placeholder)}</option>`+items.map(v=>`<option value="${esc(v)}">${esc(v)}</option>`).join('');
  el.value=current||'';
}
function populateFilters(){
  const f=cm.report?.filters||{};
  setOptions('cmDomain',f.domains||[],cm.filters.domain,'全部主域名');
  setOptions('cmGroup',f.groups||[],cm.filters.group,'全部服务分组');
}

function statusMatches(ch){
  const status=cm.filters.status;
  if(!status)return true;
  if(status==='historical')return !ch.current;
  if(+ch.status===-1)return false;
  if(status==='enabled')return ch.current&&+ch.status===1;
  return ch.current&&+ch.status!==1;
}
function sortByMetric(rows,name){
  if(cm.sort==='name')return rows.sort((a,b)=>compareNames(a[name],b[name]));
  return rows.sort((a,b)=>metric(b.usage)-metric(a.usage)||(+b.usage.requests||0)-(+a.usage.requests||0)||String(a[name]||'').localeCompare(String(b[name]||''),'zh-CN'));
}
function compareNames(a,b){return String(a||'').localeCompare(String(b||''),'zh-CN',{sensitivity:'base',numeric:true})}
function inactiveUnconfiguredDomain(domain){
  // A mergeable hostname (domain.configured) is not account/rate configuration.
  // Judge against the original domain, not a filtered subset of its channels.
  const configured=domain.upstream?.configured||domain.finance?.configured||(+domain.rate_config?.configured_channels||0)>0;
  const active=[...(domain.vendors||[]).flatMap(v=>v.channels||[]),...(domain.hk_channels||[])].some(ch=>ch.current&&+ch.status===1);
  return !configured&&!active;
}
function domainSortRank(domain){
  if(domain.retiring===true)return 2;
  return inactiveUnconfiguredDomain(domain)?1:0;
}
function domainSortDescription(){
  const order=cm.sort==='name'?'按名称 A–Z 排序':'按 '+metricLabel()+' 从高到低排序';
  return order+'；未配置且无当前启用渠道的上游置后，标记“停止使用”的上游单独列在最后';
}
function channelUsageComplete(){return cm.report?.meta?.data_coverage?.complete===true}
function usageMetric(value,formatter){
  if(!window.channelDataStatus.known(value))return '—';
  const coverage=cm.report?.meta?.data_coverage||{};
  // A recorded subtotal is useful even with gaps. No records plus no signed
  // hours is still unknown, not evidence of zero traffic or zero revenue.
  if(+value===0&&!channelUsageComplete()&&!(coverage.effective_hours||coverage.completed_hours))return '—';
  return formatter(value);
}
function matchedChannel(source,q,domainHit){
  if(!statusMatches(source))return null;
  if(q&&!domainHit&&!source.name.toLowerCase().includes(q)&&!(source.host||'').toLowerCase().includes(q)&&String(source.id)!==q&&!('#'+source.id).includes(q))return null;
  let groups=[...(source.groups||[])],usage={...source.usage};
  if(cm.filters.group){
    const found=groups.find(g=>g.name===cm.filters.group);
    if(!found&&!(source.configured_groups||[]).includes(cm.filters.group))return null;
    groups=found?[found]:[];usage=found?{...found.usage}:zero();
  }
  return {...source,usage,groups};
}
function filteredDomains(){
  const q=cm.filters.search,site=hkOn()?cm.filters.site:'';
  const out=[];
  for(const sourceDomain of cm.report?.domains||[]){
    if(cm.filters.domain&&sourceDomain.domain!==cm.filters.domain)continue;
    const domainHit=q&&sourceDomain.domain.toLowerCase().includes(q);
    const domain={...sourceDomain,sortRank:domainSortRank(sourceDomain),usage:zero(),usageHK:zero(),groups:[],vendors:[],hk_channels:[]};
    const domainGroups=new Map();
    for(const channel of site==='main'?[]:sourceDomain.hk_channels||[]){
      const kept=matchedChannel(channel,q,domainHit);
      if(kept){domain.hk_channels.push(kept);add(domain.usageHK,kept.usage)}
    }
    for(const sourceVendor of site==='hk'?[]:sourceDomain.vendors||[]){
      const vendor={...sourceVendor,usage:zero(),channels:[]};
      for(const sourceChannel of sourceVendor.channels||[]){
        const channel=matchedChannel(sourceChannel,q,domainHit);
        if(!channel)continue;
        const {usage,groups}=channel;
        vendor.channels.push(channel);add(vendor.usage,usage);add(domain.usage,usage);
        for(const group of groups){
          const current=domainGroups.get(group.name)||zero();add(current,group.usage);domainGroups.set(group.name,current);
        }
      }
      if(vendor.channels.length){sortByMetric(vendor.channels,'name');domain.vendors.push(vendor)}
    }
    if(domain.vendors.length||domain.hk_channels.length){
      sortByMetric(domain.vendors,'name');
      domain.groups=[...domainGroups.entries()].map(([name,usage])=>({name,usage}));sortByMetric(domain.groups,'name');
      out.push(domain);
    }
  }
  // Stable partition after the selected ordering: unused/unconfigured upstreams
  // stay visible and searchable, but cannot displace usable ones at the top.
  if(site==='hk'&&cm.sort!=='name')out.sort((a,b)=>metric(b.usageHK)-metric(a.usageHK)||compareNames(a.domain,b.domain));
  else sortByMetric(out,'domain');
  return out.sort((a,b)=>Number(a.sortRank)-Number(b.sortRank));
}

function statusLabel(ch){
  if(!ch.current)return'<span class="cm-status historical">历史记录</span>';
  if(+ch.status===-1)return'<span class="cm-status historical">状态未同步</span>';
  if(+ch.status===1)return'<span class="cm-status enabled">启用</span>';
  if(+ch.status===3)return'<span class="cm-status disabled">自动禁用</span>';
  return'<span class="cm-status disabled">停用</span>';
}
const pct=n=>(+n*100).toFixed(2)+'%';
function multiplierGap(n){
  const value=Math.abs(+n)<1e-9?0:+n;
  const number=Math.abs(value).toFixed(4).replace(/0+$/,'').replace(/\.$/,'')||'0';
  return `${value>0?'+':value<0?'-':''}${number}x`;
}
function formatMultiplier(value){
  const n=Number(value);
  if(!Number.isFinite(n)||n<=0)return'—';
  return `${n.toFixed(2).replace(/0+$/,'').replace(/\.$/,'')}×`;
}
function stabilityText(value){
  if(value===null||value===undefined||value==='')return'—';
  const n=Number(value);
  return Number.isFinite(n)?`${n.toFixed(2)}%`:'—';
}
function channelGroupFor(ch,name){
  return (ch.groups||[]).find(group=>group.name===name)||{name,usage:zero(),finance:{}};
}
function channelGroupRows(domain,group){
  const finance=group.finance||{};
  return group.channels.map(({channel,groupData})=>{
    const usage=groupData.usage||zero();
    const f=groupData.finance||finance;
    const conflict=!!f.upstream_conflict;
    const gap=!conflict&&f.site_configured&&f.upstream_configured?multiplierGap(f.multiplier_gap):'—';
    return `<div class="cm-group-channel-row">
      <div class="cm-channel-name"><b>#${channel.id} ${esc(channel.name)}</b><small data-tm-channel="${esc(channel.id)}"></small>${economicsChannelLine(domain,channel.id)}</div>
      <div class="cm-group-rate"><b>${conflict?'配置冲突':formatMultiplier(f.upstream_effective_multiplier)}</b></div>
      <div class="cm-group-gap"><b>${gap}</b></div>
      <div class="cm-group-models"><b>${nfmt(channel.model_count)} 个模型</b></div>
      <div>${statusLabel(channel)}</div>
      <div class="cm-group-stability"><b>${channelUsageComplete()?stabilityText(channel.stability):'—'}</b>${channel.stability_basis==='legacy'?'<small title="历史成功率按原统计口径计算；金额与用量不受影响">历史口径</small>':channel.stability_basis==='mixed'?'<small title="区间包含不同成功率口径，待统一后显示；金额与用量正常统计">口径更新中</small>':''}</div>
	  <span class="cm-number">${usageMetric(usage.requests,nfmt)}</span>
	  <span class="cm-number">${usageMetric(usage.tokens,compact)}</span>
	  <span class="cm-number">${usageMetric(usage.cost_usd,usd)}</span>
    </div>`;
  }).join('')||'<div class="cm-no-groups">该服务分组暂无渠道用量</div>';
}
function domainServiceGroups(domain){
  const groups=new Map();
  for(const channel of domain.vendors.flatMap(vendor=>vendor.channels||[])){
    const names=new Set([...(channel.groups||[]).map(group=>group.name),...(channel.configured_groups||[])]);
    for(const name of names){
      if(!name)continue;
      let group=groups.get(name);
      if(!group){group={name,usage:zero(),channels:[],finance:{}};groups.set(name,group)}
      const groupData=channelGroupFor(channel,name);
      add(group.usage,groupData.usage);
      if(group.channels.every(item=>item.channel.id!==channel.id))group.channels.push({channel,groupData});
      if(!group.finance?.complete&&groupData.finance)group.finance=groupData.finance;
    }
  }
  return [...groups.values()].sort((a,b)=>metric(b.usage)-metric(a.usage)||b.usage.requests-a.usage.requests||a.name.localeCompare(b.name,'zh-CN'));
}
function groupSection(domain,group,index,domainTotal){
  const key=`${domain.key}:group:${group.name}`,open=!cm.collapsedGroups.has(key);
  const f=group.finance||{},active=group.channels.filter(item=>metric(item.groupData.usage)>0).length;
  const models=group.channels.reduce((total,item)=>total+(+item.channel.model_count||0),0);
  const share=metric(domainTotal)>0?metric(group.usage)/metric(domainTotal)*100:0;
  const activity=`本期 ${nfmt(active)} 个渠道有请求`;
  return `<section class="cm-group-section${open?' open':''}">
    <header class="cm-group-head" role="button" tabindex="0" aria-expanded="${open}" data-cm-group-toggle="${esc(key)}">
      <div class="cm-group-title"><b>${hkOn()&&domainSites(domain).hk?siteTag('main'):''}${esc(group.name)}</b><span>网站分组倍率 ${formatMultiplier(f.site_multiplier)}</span><small>${group.channels.length} 个候选渠道 · ${nfmt(models)} 个配置模型 · ${activity}</small></div>
	  <div class="cm-group-metrics"><span><small>请求数</small><b>${usageMetric(group.usage.requests,nfmt)}</b></span><span><small>Tokens</small><b>${usageMetric(group.usage.tokens,compact)}</b></span><span><small>用户侧消费</small><b>${usageMetric(group.usage.cost_usd,usd)}</b></span><span><small>域名消费占比</small><b>${metric(domainTotal)>0?share.toFixed(1)+'%':'—'}</b></span></div>
      <i class="cm-group-chevron">${open?'−':'+'}</i>
    </header>
    ${open?`<div class="cm-group-body"><div class="cm-group-channel-head"><span>渠道 ID / 渠道名</span><span>上游折算倍率</span><span>倍率差</span><span>关联模型</span><span>状态</span><span>稳定性</span><span>请求数</span><span>Tokens</span><span>用户侧消费</span></div>${channelGroupRows(domain,group)}</div>`:''}
  </section>`;
}
// 香港站没有同步倍率、模型和稳定性，这些列留空，不当作 0。
function hkGroupSections(domain){
  const groups=new Map();
  for(const channel of domain.hk_channels||[]){
    const own=(channel.groups||[]).length?channel.groups:[{name:'',usage:zero()}];
    for(const g of own){
      const group=groups.get(g.name)||{name:g.name,usage:zero(),rows:[]};
      add(group.usage,g.usage);group.rows.push({channel,usage:g.usage});groups.set(g.name,group);
    }
  }
  return [...groups.values()].sort((a,b)=>(a.name==='')-(b.name==='')||metric(b.usage)-metric(a.usage)||compareNames(a.name,b.name)).map(group=>{
    const key=`${domain.key}:hk:group:${group.name}`,open=!cm.collapsedGroups.has(key),total=metric(domain.usageHK);
    const rows=[...group.rows].sort((a,b)=>metric(b.usage)-metric(a.usage)||a.channel.id-b.channel.id).map(({channel,usage})=>`<div class="cm-group-channel-row">
      <div class="cm-channel-name"><b>${siteTag('hk')}#${channel.id} ${esc(channel.name)}</b>${channel.host?`<small>${esc(channel.host)}</small>`:''}</div>
      <div class="cm-group-rate"><b>—</b></div><div class="cm-group-gap"><b>—</b></div><div class="cm-group-models"><b>—</b></div>
      <div>${statusLabel(channel)}</div><div class="cm-group-stability"><b>—</b></div>
      <span class="cm-number">${nfmt(usage.requests)}</span><span class="cm-number">${compact(usage.tokens)}</span><span class="cm-number">${usd(usage.cost_usd)}</span>
    </div>`).join('');
    return `<section class="cm-group-section${open?' open':''}">
    <header class="cm-group-head" role="button" tabindex="0" aria-expanded="${open}" data-cm-group-toggle="${esc(key)}">
      <div class="cm-group-title"><b>${siteTag('hk')}${group.name?esc(group.name):'本期没有用量的渠道'}</b><small>${group.rows.length} 个渠道</small></div>
      <div class="cm-group-metrics"><span><small>请求数</small><b>${nfmt(group.usage.requests)}</b></span><span><small>Tokens</small><b>${compact(group.usage.tokens)}</b></span><span><small>用户侧消费</small><b>${usd(group.usage.cost_usd)}</b></span><span><small>占该上游香港站</small><b>${total>0?(metric(group.usage)/total*100).toFixed(1)+'%':'—'}</b></span></div>
      <i class="cm-group-chevron">${open?'−':'+'}</i>
    </header>
    ${open?`<div class="cm-group-body"><div class="cm-group-channel-head"><span>渠道 ID / 渠道名</span><span>上游折算倍率</span><span>倍率差</span><span>关联模型</span><span>状态</span><span>稳定性</span><span>请求数</span><span>Tokens</span><span>用户侧消费</span></div>${rows}</div>`:''}
  </section>`;
  }).join('');
}
// 卡片上的用量：主站在上、香港站在下，各算各的。
function siteMetric(domain,name,formatter){
  const main=`<b>${usageMetric(domain.usage[name],formatter)}</b>`,hk=(domain.hk_channels||[]).length;
  if(!hk)return main;
  if(!domain.vendors.length)return `<b>${formatter(domain.usageHK[name])}</b><em class="cm-domain-metric-note neutral">香港站</em>`;
  return `${main}<em class="cm-domain-metric-note neutral">香港站另计 ${formatter(domain.usageHK[name])}</em>`;
}
function siteTotal(main,hk,name,formatter,note){
  const state=cm.report.hk;
  if(!state)return `<b>${usageMetric(main[name],formatter)}</b><span>${note}</span>`;
  const hkText=state.available?formatter(hk[name]):'—';
  if(cm.filters.site==='hk')return `<b>${hkText}</b><span>仅香港站</span>`;
  return `<b>${usageMetric(main[name],formatter)}</b><span>${cm.filters.site==='main'?'仅主站':`主站 · 香港站另计 ${hkText}`}</span>`;
}
function upstreamRunway(upstream){
  const assessment=upstream?.assessment||{},days=Number(assessment.estimated_runway_days);
  const required=Number(assessment.required_balance_usd);
  const partial=assessment.partial_history?`（新接入，历史补齐中，暂按已同步的近 ${Number(assessment.lookback_days||0)} 天估算，结果可能偏高或偏低）`:'';
  const recentRate=Number(assessment.recent_daily_cost_usd),recentKnown=assessment.recent_daily_cost_usd!=null&&Number.isFinite(recentRate);
  const byRecent=assessment.runway_basis==='recent_24h'&&recentKnown;
  const recentNote=recentKnown?`；最近 24 小时消费速度 ${usd(recentRate)}/天${byRecent?'（高于近期日均，按此估算）':''}`:assessment.runway_basis?'；最近 24 小时数据不完整，未参与估算':'';
  const rateText=byRecent?`最近 24 小时消费速度 ${usd(recentRate)}/天`:`近 ${Number(assessment.lookback_days||0)} 个完整自然日上游账面日均消费 ${usd(assessment.average_daily_cost_usd||0)}`;
  const basis=`${rateText} × 余额保障 ${Number(assessment.threshold_days||0).toFixed(1)} 天；近 ${Number(assessment.lookback_days||0)} 日日均 ${usd(assessment.average_daily_cost_usd||0)}${recentNote}；上游账单覆盖率 ${Number(assessment.coverage_pct||0).toFixed(1)}%${partial}`;
  const title=assessment.available&&assessment.status!=='idle'&&Number.isFinite(required)?`动态最低余额 ${usd(required)} = ${basis}`:`动态余额评估：${basis}`;
  if(!assessment.available)return {text:assessment.reason?`暂不可评估：${assessment.reason}`:'暂不可评估',basis:'',cls:'pending',title};
  if(assessment.status==='idle')return {text:assessment.reason||'近期无显著消耗',basis:'',cls:'neutral',title};
  if(!Number.isFinite(days))return {text:'暂不可评估',basis:'',cls:'pending',title};
  const cls=assessment.status==='critical'?'bad':assessment.status==='warning'?'warn':assessment.status==='healthy'?'ready':'neutral';
  const hours=days<2?`（${(days*24).toFixed(1)} 小时）`:'';
  return {text:`预计可用 ${days.toFixed(1)} 天${hours}`,basis:byRecent?`按最近 24 小时消费速度 ${usd(recentRate)}/天估算（近 ${Number(assessment.lookback_days||0)} 日日均 ${usd(assessment.average_daily_cost_usd||0)}）`:`按近 ${Number(assessment.lookback_days||0)} 日原始账单日均 ${usd(assessment.average_daily_cost_usd||0)} 估算${assessment.partial_history?'（历史补齐中）':''}`,cls,title};
}
function upstreamSummary(upstream,hk=false){
  if(!upstream?.configured)return `<span class="pending">${hk?'余额未接入':'余额未配置'}</span>`;
  const balance=window.channelDataStatus.known(upstream.balance_usd)?`余额 ${usd(upstream.balance_usd)}`:'余额 —';
  const runway=upstreamRunway(upstream),estimate=` · ${esc(runway.text)}`;
  return `<span class="${runway.cls}" title="${esc(runway.title)}">${esc(upstream.provider_name||upstream.provider)}${upstream.enabled?'':' · 已停用'} · ${balance}${estimate}</span>`;
}
function economicsDomain(domain){
  const name=String(domain?.domain||domain||'').toLowerCase();
  return (cm.economics?.domains||[]).find(item=>String(item.domain||'').toLowerCase()===name)||null;
}
function economicsChannel(domain,channelID){
  return (economicsDomain(domain)?.channels||[]).find(item=>+item.channel_id===+channelID)||null;
}
function economicsMoneyLabel(value,known=true){
  return known&&value?.display?value.display:'不可判定';
}
function economicsReason(reason){
  return ({account_epoch_overlap:'账户代际冲突',refund_unallocated:'存在未归属退款',publication_missing:'小时发布缺失',coverage_incomplete:'证据未闭合'})[reason]||'证据未闭合';
}
function economicsCoverageLabel(coverage){
  if(!coverage)return'等待生成';
  if(coverage.complete)return`${nfmt(coverage.verified_hours)}/${nfmt(coverage.expected_hours)} 小时已核验`;
  return`${nfmt(coverage.verified_hours)}/${nfmt(coverage.expected_hours)} 小时已核验 · 缺失 ${nfmt(coverage.missing_hours)} · 未知 ${nfmt(coverage.unknown_hours)}`;
}
function economicsStrip(domain){
  if(!cm.economics)return cm.economicsError?`<section class="cm-economics-note warn">精确成本账本本次未读取：${esc(cm.economicsError)}。原有渠道用量不受影响。</section>`:'';
  const item=economicsDomain(domain);
  if(!item)return'<section class="cm-economics-note">该主域名尚未进入精确成本白名单。</section>';
  const totals=item.totals||{},coverage=item.coverage||{};
  const state=totals.profit_known?'ready':'warn';
  return `<section class="cm-economics-panel ${state}">
    <header><div><b>精确成本与利润</b><small>服务端权威小时账本 · 不从页面粗算</small></div><span class="${state}">${esc(economicsCoverageLabel(coverage))}</span></header>
    <div class="cm-economics-metrics">
      <span><small>本地净收入</small><b>${economicsMoneyLabel(totals.revenue,totals.revenue_known)}</b></span>
      <span><small>上游账面成本</small><b>${economicsMoneyLabel(totals.upstream_cost,totals.upstream_cost_known)}</b></span>
      <span><small>上游修正成本</small><b>${economicsMoneyLabel(totals.corrected_cost,totals.corrected_cost_known)}</b></span>
      <span><small>毛利润</small><b>${economicsMoneyLabel(totals.profit,totals.profit_known)}</b></span>
      <span><small>毛利率</small><b>${totals.profit_known?esc(totals.margin_display||'不可判定'):'不可判定'}</b></span>
      <span><small>口径</small><b>${totals.profit_known?'已闭合':esc(economicsReason(totals.unknown_reason))}</b></span>
    </div>${economicsChart(domain)}
  </section>`;
}

const proposalValue=(row,snake,pascal)=>row?.[snake]??row?.[pascal];
function reportDomain(key){
  return (cm.report?.domains||[]).find(item=>String(item.key||item.domain)===String(key))||null;
}
function prepareCostLedgerNavigation(){
  if(!cm.navigationCostLedgerDomain)return;
  const domain=(cm.report?.domains||[]).find(item=>String(item.domain||'').trim().toLowerCase()===cm.navigationCostLedgerDomain);
  if(!domain)return;
  const key=String(domain.key||domain.domain);
  cm.expandedDomains.add(key);
  cm.costLedgerOpen.add(key);
}
function focusNavigatedCostSource(){
  if(!cm.navigationCostSourceRef)return;
  requestAnimationFrame(()=>{
    const target=document.querySelector('.cm-cost-source.navigation-focus');
    if(!target)return;
    target.scrollIntoView({block:'center',behavior:'smooth'});
    cm.navigationCostSourceRef='';
    setTimeout(()=>target.classList.remove('navigation-focus'),2600);
  });
}
function domainChannels(domain){
  const byID=new Map();
  for(const vendor of domain?.vendors||[])for(const channel of vendor.channels||[])if(channel.current)byID.set(+channel.id,channel);
  return [...byID.values()].sort((a,b)=>+a.id-+b.id);
}
function costHistoricalChannels(domain,data){
  // Old servers retain their current options. Ownership responses alone never
  // create a selectable channel: it must exist in the local domain directory.
  const rows=Array.isArray(data.historicalChannels)?data.historicalChannels:domainChannels(domain);
  return rows.filter(channel=>channel&&Number.isSafeInteger(+channel.id)&&+channel.id>0);
}
function costHistoryHourInput(ts){
  if(!Number.isSafeInteger(ts)||ts<0||ts%3600)return '';
  const date=new Date((ts+8*3600)*1000);
  return Number.isFinite(date.getTime())?date.toISOString().slice(0,16):'';
}
function parseCostHistoryHour(value){
  if(!/^\d{4}-\d{2}-\d{2}T\d{2}:00$/.test(String(value||'')))return NaN;
  const ts=Date.parse(`${value}:00+08:00`)/1000;
  return costHistoryHourInput(ts)===value?ts:NaN;
}
function costHistoryBindingFields(domain,data,source,index,exactCandidateID){
  const channels=costHistoricalChannels(domain,data),binding=source.current_binding;
  const candidateAvailable=channels.some(channel=>+channel.id===exactCandidateID);
  const channelID=+(proposalValue(binding,'local_channel_id','LocalChannelID')||(!binding&&candidateAvailable?exactCandidateID:0));
  const options=channels.map(channel=>`<option value="${+channel.id}" ${channelID===+channel.id?'selected':''}>#${+channel.id} ${esc(channel.name)}${channel.current===false?'（已删除，仅历史）':''}</option>`).join('');
  return `<div class="cm-cost-history"><label><span>历史归属方式 · 与未来配置分开</span><select data-cost-history-mode><option value="allocated">指定本地渠道</option><option value="shared">历史共享 · 不分摊</option></select></label><label><span>历史回填渠道</span><select data-cost-history-channel><option value="0">请选择历史归属渠道</option>${options}</select></label><label><span>开始时间 · 北京时间</span><input type="datetime-local" step="3600" data-cost-history-from value="${costHistoryHourInput(+source.first_hour)}"></label><label><span>结束时间 · 不含此小时</span><input type="datetime-local" step="3600" data-cost-history-to value="${costHistoryHourInput(+source.last_hour+3600)}"></label><button type="button" data-cm-cost-history-binding="${esc(String(domain.key||domain.domain))}" data-source-index="${index}" ${!channels.length?'disabled':''}>预演并回填所选时段</button><small>单次最多 90 天；可分段补齐，不能与已确认归属重叠。仅处理所选范围内已有证据的小时。历史共享保留账户成本，不猜测渠道分摊；当前令牌匹配不代表历史归属。</small></div>`;
}
function updateCostHistoryMode(mode){
  const row=mode.closest('.cm-cost-history'),channel=row?.querySelector('[data-cost-history-channel]'),button=row?.querySelector('[data-cm-cost-history-binding]');
  if(!channel||!button)return;
  channel.disabled=mode.value==='shared';
  if(channel.disabled)channel.value='0';
  button.disabled=mode.value!=='shared'&&channel.options.length<=1;
}
function costLedgerStatus(status){
  return ({pending:'待审批',scheduled:'待生效',applied:'已生效',rejected:'已驳回',rollback_scheduled:'回滚待生效',rolled_back:'已回滚',conflict:'冲突',cancelled:'已取消'})[status]||status||'未知';
}
function costClosureAllowed(domain){
  const capability=cm.report?.cost_closure;
  return !!cm.report?.finance?.can_edit&&!!capability?.enabled&&(capability.domains||[]).some(value=>String(value).toLowerCase()===String(domain?.domain||'').toLowerCase());
}
function costClosureRecoveryAllowed(domain){
  const capability=cm.report?.cost_closure;
  return !!cm.report?.finance?.can_edit&&(capability?.recovery_domains||[]).some(value=>String(value).toLowerCase()===String(domain?.domain||'').toLowerCase());
}
function costClosureAccessible(domain){return costClosureAllowed(domain)||costClosureRecoveryAllowed(domain)}
function costLedgerPanel(domain){
  if(!costClosureAccessible(domain))return'';
  const key=String(domain.key||domain.domain),open=cm.costLedgerOpen.has(key),data=cm.costLedger.get(key);
  const pending=(data?.proposals||[]).filter(row=>['pending','scheduled','rollback_scheduled'].includes(String(proposalValue(row,'status','Status')))).length;
  const recoveryOnly=!costClosureAllowed(domain);
  if(!open)return `<section class="cm-cost-ledger-closed"><button type="button" data-cm-cost-ledger="${esc(key)}">倍率证据与变更台账${pending?` · ${nfmt(pending)} 待处理`:''}</button><span>${recoveryOnly?'安全闸门已关闭 · 仅可查看和取消待生效任务':'来源映射、历史变更、审批与回滚'}</span></section>`;
  let body='<div class="cm-cost-ledger-loading">正在读取本地计价证据…</div>';
  if(data?.error)body=`<div class="cm-cost-ledger-error">${esc(data.error)}</div>`;
  else if(data&&!data.loading)body=(recoveryOnly?'':costSourceRows(domain,data)+financeVersionRows(data))+pricingProposalRows(domain,data);
  return `<section class="cm-cost-ledger"><header><div><b>倍率证据与变更台账</b><small>${recoveryOnly?'安全闸门已关闭；待生效任务已停止执行，仅保留查看和取消入口':'自动发现只生成候选；审批后在下一整点原子生效，可取消、驳回或回滚'}</small></div><span class="cm-cost-ledger-actions">${recoveryOnly?'':`<button type="button" data-cm-cost-ownership="${esc(key)}">精确核对令牌归属</button>`}<button type="button" data-cm-cost-ledger="${esc(key)}">收起</button></span></header>${body}</section>`;
}
function costSourceRows(domain,data){
  const sources=data.sources||[],channels=domainChannels(domain);
  const ownershipByRef=new Map((data.ownership?.matches||[]).map(item=>[String(item.source_ref||''),item]));
  const rows=sources.map((source,index)=>{
    const binding=source.current_binding||null,ownership=ownershipByRef.get(String(source.source_ref||''));
    const exactCandidate=ownership?.state==='exact_unique'?ownership.candidates?.[0]:null;
    // Exact key ownership is a read-only candidate. It may prefill an empty
    // form, but the existing preview + two confirmations remain the only path
    // that can persist historical attribution.
    const exactCandidateID=+(exactCandidate?.channel_id||0),candidateAvailable=channels.some(channel=>+channel.id===exactCandidateID);
    const suggestedChannelID=!binding&&candidateAvailable?exactCandidateID:0;
    const mode=String(proposalValue(binding,'allocation_mode','AllocationMode')||(suggestedChannelID?'allocated':'unallocated'));
    const channelID=+(proposalValue(binding,'local_channel_id','LocalChannelID')||suggestedChannelID||0);
    const channelOptions=channels.map(channel=>`<option value="${+channel.id}" ${channelID===+channel.id?'selected':''}>#${+channel.id} ${esc(channel.name)}</option>`).join('');
    const groups=(source.source_groups||[]).slice(0,3),models=(source.upstream_models||[]).slice(0,3),identity=String(source.source_ref||'').slice(-8);
    const historyCount=Number(source.historical_binding_count||0),sharedCount=Number(source.historical_shared_binding_count||0);
    const historyNote=historyCount?`已有 ${nfmt(historyCount)} 段历史归属${sharedCount>0?` · 其中 ${nfmt(sharedCount)} 段共享不分摊`:''}`:'历史回填使用下方独立选择，不改变未来配置';
    let ownershipNote='';
    if(ownership?.state==='exact_unique')ownershipNote=`密钥精确匹配：#${nfmt(exactCandidateID)} ${exactCandidate?.name||''}${candidateAvailable?'；已作为候选预填，回填前仍会校验历史时段证据':costHistoricalChannels(domain,data).some(channel=>+channel.id===exactCandidateID)?'；已作为历史回填候选，未来配置保持不变，历史归属仍需人工核实':'；本地渠道目录中不可选，需核对快照与主域名'}`;
    else if(ownership?.state==='exact_shared')ownershipNote=`同一上游 Key 被 ${nfmt(ownership.candidates?.length||0)} 个本地渠道共用，不能自动归属`;
    else if(ownership?.state==='unmatched')ownershipNote='当前令牌 Key 未匹配本地渠道';
    else if(ownership?.state==='token_unavailable')ownershipNote='历史或已删除令牌，无法在线精确核对';
    const focusClass=cm.navigationCostSourceRef===String(source.source_ref||'')?' navigation-focus':'';
    return `<article class="cm-cost-source${focusClass}"><div><b>${esc(groups.join(' / ')||'未命名分组')} · ${esc(models.join(' / ')||'未知模型')}</b><small>来源 …${esc(identity)} · ${nfmt(source.dimension_count)} 个计价维度 · ${nfmt(source.requests)} 请求 · ${shortDateTime(source.first_hour)} 至 ${shortDateTime(source.last_hour)}</small><small>${esc(historyNote)}</small>${ownershipNote?`<small class="cm-cost-ownership ${esc(ownership.state)}">${esc(ownershipNote)}</small>`:''}</div><label><span>未来归属方式</span><select data-cost-mode>${['allocated','shared','unallocated'].map(value=>`<option value="${value}" ${mode===value?'selected':''}>${value==='allocated'?'指定本地渠道':value==='shared'?'共享/无法拆分':'暂不归属'}</option>`).join('')}</select></label><label><span>未来本地渠道</span><select data-cost-channel ${mode!=='allocated'?'disabled':''}><option value="0">请选择</option>${channelOptions}</select></label><span class="cm-cost-source-actions"><button type="button" data-cm-cost-binding="${esc(String(domain.key||domain.domain))}" data-source-index="${index}">下个整点生效</button></span>${costHistoryBindingFields(domain,data,source,index,exactCandidateID)}</article>`;
  }).join('');
  const ownershipSummary=data.ownership?`<p class="cm-cost-ownership-summary">精确唯一 ${nfmt(data.ownership.exact_unique)} · 共用 ${nfmt(data.ownership.exact_shared)} · 未匹配 ${nfmt(data.ownership.unmatched)} · 历史令牌不可用 ${nfmt(data.ownership.token_unavailable)}；核对结果仅供人工确认，不会自动写入。</p>`:'';
  const directoryNote=data.historicalChannelsTruncated?'<p class="cm-cost-limit">历史渠道目录超过展示上限，仅显示前 500 个；未展示渠道不会被自动归属。</p>':!Array.isArray(data.historicalChannels)?'<p class="cm-cost-limit">历史渠道目录暂不可用，目前仅保留经营视图中的当前渠道选项。</p>':'';
  return `<div class="cm-cost-ledger-block"><h4>上游计价来源映射 <small>${nfmt(sources.length)} 个</small></h4>${ownershipSummary}${directoryNote}${data.sourcesTruncated?'<p class="cm-cost-limit">来源超过安全展示上限，当前仅显示最近 500 个；未展示来源不会被自动归属。</p>':''}${rows||'<p class="cm-cost-empty">当前账户代际还没有已核验的上游计价来源。</p>'}</div>`;
}
function pricingProposalRows(domain,data){
  const proposals=data.proposals||[];
  const canMutate=costClosureAllowed(domain);
  const rows=proposals.map((row,index)=>{
    const status=String(proposalValue(row,'status','Status')||''),activation=row.activation||null;
    const proposalKey=String(proposalValue(row,'proposal_key','ProposalKey')||'');
    const evidenceFrom=+proposalValue(row,'evidence_from_hour','EvidenceFromHour')||0,evidenceTo=+proposalValue(row,'evidence_to_hour','EvidenceToHour')||0;
    const oldValue=proposalValue(row,'old_value','OldValue'),newValue=proposalValue(row,'new_value','NewValue');
    let actions='';
    if(status==='pending'&&canMutate)actions=`<button type="button" data-cm-proposal-action="approve" data-cm-ledger-domain="${esc(String(domain.key||domain.domain))}" data-proposal-index="${index}">审批并排期</button><button class="danger" type="button" data-cm-proposal-action="reject" data-cm-ledger-domain="${esc(String(domain.key||domain.domain))}" data-proposal-index="${index}">驳回</button>`;
    else if((status==='scheduled'||status==='rollback_scheduled')&&activation)actions=`<button class="danger" type="button" data-cm-activation-cancel data-cm-ledger-domain="${esc(String(domain.key||domain.domain))}" data-proposal-index="${index}">取消待生效</button>`;
    else if(status==='applied'&&canMutate&&proposalValue(row,'rollback_allowed','RollbackAllowed'))actions=`<button class="danger" type="button" data-cm-proposal-action="rollback" data-cm-ledger-domain="${esc(String(domain.key||domain.domain))}" data-proposal-index="${index}">排期回滚</button>`;
    const activationText=activation?` · ${costLedgerStatus(activation.status)} ${shortDateTime(activation.effective_at)}`:'',impact=proposalValue(row,'impact','Impact'),impactRows=proposalValue(impact,'rows','Rows')||[];
    const impactTotal=+(proposalValue(row,'impact_total','ImpactTotal')||impactRows.length),impactTruncated=!!proposalValue(row,'impact_truncated','ImpactTruncated');
    const rollbackAllowed=!!proposalValue(row,'rollback_allowed','RollbackAllowed'),impactFallback=status==='applied'&&!rollbackAllowed?'历史版本，不可直接回滚':'尚未生成倍率补丁';
    const impactHTML=impactRows.length?`<div class="cm-proposal-impact"><b>实际影响 ${nfmt(impactTotal)} 个服务分组${impactTruncated?' · 当前预览前 20 个，操作时读取完整清单':''}</b>${impactRows.map(item=>{const before=proposalValue(item,'before','Before')||{},after=proposalValue(item,'after','After')||{};return `<span>${esc(proposalValue(before,'group','Group')||'未知分组')}：${esc(proposalValue(before,'multiplier','Multiplier'))}× × ${esc(proposalValue(before,'discount_factor','DiscountFactor'))} → ${esc(proposalValue(after,'multiplier','Multiplier'))}× × ${esc(proposalValue(after,'discount_factor','DiscountFactor'))}</span>`}).join('')}</div>`:`<p class="cm-impact-error">影响范围不可确认：${esc(proposalValue(row,'impact_error','ImpactError')||impactFallback)}</p>`;
    return `<article class="cm-pricing-proposal"><div class="cm-proposal-main"><b>#${nfmt(proposalValue(row,'local_channel_id','LocalChannelID'))} ${esc(proposalValue(row,'source_group','SourceGroup')||'未知上游分组')}</b><span class="status ${esc(status)}">${esc(costLedgerStatus(status))}</span><strong>${esc(oldValue)} → ${esc(newValue)}</strong></div><small>${esc(proposalValue(row,'value_kind','ValueKind')||'倍率')} · 证据 ${shortDateTime(evidenceFrom)} 至 ${shortDateTime(evidenceTo)} · ${nfmt(proposalValue(row,'verified_hours','VerifiedHours'))} 小时 / ${nfmt(proposalValue(row,'evidence_requests','EvidenceRequests'))} 请求${esc(activationText)}</small>${impactHTML}${activation?.last_error?`<p>${esc(activation.last_error)}</p>`:''}<div class="cm-proposal-actions" data-proposal-key="${esc(proposalKey)}">${actions}</div></article>`;
  }).join('');
  return `<div class="cm-cost-ledger-block"><h4>倍率变化与审批历史 <small>${nfmt(proposals.length)} 条</small></h4>${data.actionableTruncated?'<p class="cm-cost-limit">待处理任务超过 500 条，当前优先显示最早的 500 条；处理后后续任务会自动进入列表。</p>':data.proposalsTruncated?'<p class="cm-cost-limit">历史记录超过安全展示上限；所有待处理任务和当前可回滚版本仍优先保留。</p>':''}${rows||'<p class="cm-cost-empty">尚未发现满足连续证据门槛的倍率变化。</p>'}</div>`;
}
function financeVersionRows(data){
  const labels={fx_benchmark:'折扣基准',site_recharge_paid:'我方充值支付',site_recharge_credit:'我方充值到账',upstream_recharge_paid:'上游充值支付',upstream_recharge_credit:'上游充值到账',site_multiplier:'网站分组倍率',upstream_multiplier:'上游基础倍率',upstream_discount_factor:'上游折扣系数',upstream_group_name:'上游分组名',record:'配置记录'};
  const rows=(data.versions||[]).map(version=>{
    const changes=(version.changes||[]).map(change=>`<li><span>${esc(change.scope)} · ${esc(change.key||'全局')} · ${esc(labels[change.field]||change.field)}</span><b>${esc(change.old_value||'—')} → ${esc(change.new_value||'—')}</b></li>`).join('');
    return `<article class="cm-finance-version"><header><b>计价版本 v${nfmt(version.version)}</b><span>生效 ${shortDateTime(version.effective_at)} · ${esc(version.updated_by||'system')}</span></header>${changes?`<ul>${changes}</ul>`:'<small>初始完整快照或当前版本没有字段变化。</small>'}${version.truncated?'<p>变更项超过 200 条，页面仅展示前 200 条。</p>':''}<code title="完整快照 SHA-256">${esc(String(version.snapshot_hash||'').slice(0,16))}…</code></article>`;
  }).join('');
  return `<div class="cm-cost-ledger-block"><h4>实际生效版本审计 <small>${nfmt((data.versions||[]).length)} 版</small></h4>${data.versionsTruncated?'<p class="cm-cost-limit">版本历史超过安全展示上限，当前仅显示最近 100 版。</p>':''}${rows||'<p class="cm-cost-empty">尚无已生效计价版本。</p>'}</div>`;
}
function toggleCostLedger(key){
  if(cm.costLedgerOpen.has(key)){cm.costLedgerOpen.delete(key);render();return}
  cm.costLedgerOpen.add(key);render();loadCostLedger(key);
}
async function loadCostLedger(key){
  const domain=reportDomain(key);if(!domain||!costClosureAccessible(domain))return;
  const generation=cm.economicsSeq,signal=cm.abort?.signal;
  const ownership=cm.costLedger.get(key)?.ownership||null;
  const seq=(cm.costLedgerSeq.get(key)||0)+1;cm.costLedgerSeq.set(key,seq);cm.costLedger.set(key,{loading:true,sources:[],proposals:[],ownership});render();
  try{
    const q='domain='+encodeURIComponent(domain.domain),recoveryOnly=!costClosureAllowed(domain);
    const [sourceRes,proposalRes]=await Promise.all([recoveryOnly?Promise.resolve(null):fetch('/channels/cost/sources?'+q,{cache:'no-store',headers:{Accept:'application/json'},signal}),fetch('/channels/cost/proposals?'+q,{cache:'no-store',headers:{Accept:'application/json'},signal})]);
    if(sourceRes?.status===401||proposalRes.status===401){location.href='/login';return}
    const sourceData=sourceRes?await sourceRes.json():{account_epoch:'',sources:[],truncated:false},proposalData=await proposalRes.json();
    if(sourceRes&&!sourceRes.ok)throw new Error(sourceData.error||`来源 HTTP ${sourceRes.status}`);
    if(!proposalRes.ok)throw new Error(proposalData.error||`台账 HTTP ${proposalRes.status}`);
    if(generation!==cm.economicsSeq||cm.costLedgerSeq.get(key)!==seq)return;
	for(const row of proposalData.proposals||[]){const proposalKey=String(proposalValue(row,'proposal_key','ProposalKey')||''),status=String(proposalValue(row,'status','Status')||'');if(status!=='pending'){cm.pricingOps.delete(proposalKey+':approve');cm.pricingOps.delete(proposalKey+':reject')}if(status!=='applied')cm.pricingOps.delete(proposalKey+':rollback')}
    cm.costLedger.set(key,{loading:false,accountEpoch:sourceData.account_epoch,sources:sourceData.sources||[],sourcesTruncated:!!sourceData.truncated,historicalChannels:sourceData.historical_channels,historicalChannelsTruncated:!!sourceData.historical_channels_truncated,proposals:proposalData.proposals||[],proposalsTruncated:!!proposalData.proposals_truncated,actionableTruncated:!!proposalData.actionable_truncated,versions:proposalData.versions||[],versionsTruncated:!!proposalData.versions_truncated,ownership});render();focusNavigatedCostSource();
  }catch(error){if(error.name==='AbortError'||generation!==cm.economicsSeq||cm.costLedgerSeq.get(key)!==seq)return;cm.costLedger.set(key,{loading:false,error:error.message||'计价台账读取失败',sources:[],proposals:[],ownership});render()}
}
async function inspectCostOwnership(key){
  const domain=reportDomain(key),data=cm.costLedger.get(key);if(!domain||!data||data.loading)return;
  const selector=`[data-cm-cost-ownership="${CSS.escape(key)}"]`,button=document.querySelector(selector);
  if(button)button.disabled=true;
  try{
    const res=await fetch('/channels/cost/source-ownership/inspect?domain='+encodeURIComponent(domain.domain),{method:'POST',headers:{Accept:'application/json'}}),result=await res.json();
    if(res.status===401){location.href='/login';return}
    if(!res.ok)throw new Error(result.error||`HTTP ${res.status}`);
    const current=cm.costLedger.get(key);if(!current)return;
    cm.costLedger.set(key,{...current,ownership:result});render();
  }catch(error){alert(error.message||'令牌归属核对失败')}
  finally{const currentButton=document.querySelector(selector);if(currentButton)currentButton.disabled=false}
}
async function saveCostBinding(key,index){
  const domain=reportDomain(key),data=cm.costLedger.get(key),source=data?.sources?.[index];if(!domain||!source)return;
  const button=document.querySelector(`[data-cm-cost-binding="${CSS.escape(key)}"][data-source-index="${index}"]`),row=button?.closest('.cm-cost-source');
  const mode=row?.querySelector('[data-cost-mode]')?.value||'unallocated',selectedChannelID=+(row?.querySelector('[data-cost-channel]')?.value||0),channelID=mode==='allocated'?selectedChannelID:0;
  if(mode==='allocated'&&!channelID){alert('指定本地渠道时必须选择一个渠道。');return}
  const current=source.current_binding||null,expected=+(proposalValue(current,'valid_from','ValidFrom')||0);
  const currentMode=String(proposalValue(current,'allocation_mode','AllocationMode')||'未配置'),currentChannel=+(proposalValue(current,'local_channel_id','LocalChannelID')||0),effective=Math.floor(Date.now()/3600000)*3600+3600;
  const reason=window.prompt('请输入来源映射的审计原因：','已核对上游令牌与本地渠道归属');if(!reason?.trim())return;
  if(!window.confirm(`来源 …${String(source.source_ref||'').slice(-8)}\n当前：${currentMode}${currentChannel?' #'+currentChannel:''}\n新配置：${mode}${channelID?' #'+channelID:''}\n生效：${dateTime(effective)}\n\n确认保存？`))return;
  const body={domain:domain.domain,account_epoch:data.accountEpoch,source_ref:source.source_ref,source_ref_kind:source.source_ref_kind,hmac_key_id:source.hmac_key_id,local_channel_id:channelID,allocation_mode:mode,reason:reason.trim(),expected_current_valid_from:expected,expected_current_signature:source.current_binding_signature||''};
  button.disabled=true;
  try{const res=await fetch('/channels/cost/bindings',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify(body)}),result=await res.json();if(!res.ok)throw new Error(result.error||`HTTP ${res.status}`);await loadCostLedger(key)}catch(error){alert(error.message||'保存来源映射失败');await loadCostLedger(key)}finally{button.disabled=false}
}
function costHistoryFailureNote(failed,total){
  // Older servers do not provide this field; absence must not imply zero.
  return Number.isSafeInteger(failed)&&failed>=0&&Number.isSafeInteger(total)&&failed<=total?`（其中失败记录 ${nfmt(failed)}）`:'';
}
async function saveHistoricalCostBinding(key,index){
  const domain=reportDomain(key),data=cm.costLedger.get(key),source=data?.sources?.[index];if(!domain||!source)return;
  const button=document.querySelector(`[data-cm-cost-history-binding="${CSS.escape(key)}"][data-source-index="${index}"]`),row=button?.closest('.cm-cost-source');
  const mode=row?.querySelector('[data-cost-history-mode]')?.value||'allocated',shared=mode==='shared';
  if(!['allocated','shared'].includes(mode)){alert('请选择有效的历史归属方式。');return}
  const channelID=shared?0:+(row?.querySelector('[data-cost-history-channel]')?.value||0);
  if(!shared&&(!channelID||!costHistoricalChannels(domain,data).some(channel=>+channel.id===channelID))){alert('历史回填请先选择目录中的历史归属渠道。');return}
  const selectedFrom=parseCostHistoryHour(row?.querySelector('[data-cost-history-from]')?.value),selectedTo=parseCostHistoryHour(row?.querySelector('[data-cost-history-to]')?.value);
  if(!Number.isSafeInteger(selectedFrom)||!Number.isSafeInteger(selectedTo)||selectedTo<=selectedFrom){alert('请选择有效的北京时间整小时时段，结束时间不包含在内。');return}
  const target=shared?'标记为历史共享，不分摊到渠道':`归属到渠道 #${channelID}`;
  const reason=window.prompt(`将来源 …${String(source.source_ref||'').slice(-8)} 的已采集历史${target}。\n请填写可追溯的核对依据：`,shared?'':'已核对上游令牌来源与本地渠道历史归属');
  if(!reason?.trim())return;
  const body={domain:domain.domain,account_epoch:data.accountEpoch,source_ref:source.source_ref,local_channel_id:channelID,allocation_mode:mode,reason:reason.trim(),valid_from:selectedFrom,valid_to:selectedTo};
  button.disabled=true;
  try{
    const previewRes=await fetch('/channels/cost/historical-bindings/preview',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify(body)}),preview=await previewRes.json();
    if(!previewRes.ok)throw new Error(preview.error||`预演 HTTP ${previewRes.status}`);
    const binding=preview.binding||{},plannedFrom=Number(proposalValue(binding,'valid_from','ValidFrom')),plannedTo=Number(proposalValue(binding,'valid_to','ValidTo'));
    if(!Number.isSafeInteger(plannedFrom)||!Number.isSafeInteger(plannedTo)||plannedFrom%3600||plannedTo%3600||plannedFrom<selectedFrom||plannedTo>selectedTo||plannedTo<=plannedFrom)throw new Error('预演范围与所选时段不一致，请刷新页面后重新预演。');
    if(shared&&(proposalValue(binding,'allocation_mode','AllocationMode')!=='shared'||proposalValue(binding,'local_channel_id','LocalChannelID')!==0||preview.temporal_overlap_quality!=='shared'))throw new Error('服务端未确认历史共享模式，已停止写入，请刷新后重试。');
    const from=costHistoryHourInput(plannedFrom).replace('T',' '),to=costHistoryHourInput(plannedTo).replace('T',' ');
    const activity=preview.has_local_activity?`所选渠道在其中 ${nfmt(preview.local_active_hours)} 个小时有活动，共 ${nfmt(preview.local_requests)} 个请求${costHistoryFailureNote(preview.local_failed_requests,preview.local_requests)}。`:'⚠ 所选渠道在这些小时没有本地请求，请重点核对归属。';
    const testActivity=Number(preview.local_test_requests||0)>0?`内部测试：${nfmt(preview.local_test_active_hours)} 个小时 / ${nfmt(preview.local_test_requests)} 请求${costHistoryFailureNote(preview.local_test_failed_requests,preview.local_test_requests)}（时段覆盖 ${(Math.max(0,Math.min(1,Number(preview.test_activity_coverage)||0))*100).toFixed(1)}%）。`:'内部测试：未发现同时段请求。';
    const coverage=Math.max(0,Math.min(1,Number(preview.activity_coverage)||0)),costCoverage=Math.max(0,Math.min(1,Number(preview.cost_activity_coverage)||0)),quality=String(preview.temporal_overlap_quality||'review'),warnings=Array.isArray(preview.risk_warnings)?preview.risk_warnings.filter(Boolean):[];
    const qualityLabel={strong:'较强',review:'需复核',weak:'弱',no_activity:'无同时段活动',invalid:'无效'}[quality]||'需复核';
    const requestBasis='本站活动包含失败记录，上游成本证据来自消费日志，不能直接用请求数差额判定漏采或扣减成本。';
    const warningText=`\n${requestBasis}`+(warnings.length?`\n风险提示：\n- ${warnings.join('\n- ')}`:'');
    const costEvidence=`上游金额：${economicsMoneyLabel(preview.evidence_billed_cost)}；其中本地有活动的同小时 ${economicsMoneyLabel(preview.active_billed_cost)}（${(costCoverage*100).toFixed(1)}%），无同小时活动 ${economicsMoneyLabel(preview.inactive_billed_cost)} / ${nfmt(preview.inactive_evidence_requests)} 请求。`;
    const details=shared?`归属：历史共享 · 不分摊\n上游已采集金额：${economicsMoneyLabel(preview.evidence_billed_cost)}（账单原值，未作充值比例修正）。\n仅核验对平的 ${nfmt(preview.will_queue_hours)} 个小时进入重算；其余不是零成本。\n账户成本只保留一次，不按请求数或 Tokens 分摊到各渠道。\n内部测试或站外使用尚未拆分，不据此确认客户毛利。`:`渠道：#${channelID} ${preview.channel_name||''}\n${activity}\n${testActivity}\n客户流量同小时覆盖：${(coverage*100).toFixed(1)}% （时段证据${qualityLabel}）\n${costEvidence}${warningText}\n注：时段和金额重叠只是复核证据，不等于上游令牌归属证明；内部测试成本不得混入客户毛利。`;
    if(!window.confirm(`回填影响预演\n来源：…${String(source.source_ref||'').slice(-8)}\n时段：${from} 至 ${to}\n上游证据：${nfmt(preview.evidence_hours)} 小时 / ${nfmt(preview.evidence_requests)} 请求\n${details}\n\n确认写入审计映射并排队重算？\n不会修改 NewAPI 渠道或未来路由。`))return;
    const finalWarning=shared?'已人工核对该来源在所选时段为共享使用，并理解本次不确认各渠道成本、也不扣除内部测试成本，仍要继续吗？':`该映射的历史归属证据为“${qualityLabel}”。\n已人工核对上游令牌、账户或变更记录，仍要继续吗？`;
    if((shared||quality!=='strong')&&!window.confirm(finalWarning))return;
    // Freeze the observed interval before confirmation; later evidence must
    // not silently extend this operation to hours the operator did not see.
    const savedBody={...body,valid_from:plannedFrom,valid_to:plannedTo};
    const res=await fetch('/channels/cost/historical-bindings',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify(savedBody)}),result=await res.json();
    if(!res.ok)throw new Error(result.error||`HTTP ${res.status}`);
    alert(`历史归属已记账，共 ${nfmt(result.evidence_hours||0)} 个证据小时。已核验小时由后台排队重算，其余等待证据核验。`);await loadCostLedger(key)
  }catch(error){alert(error.message||'历史来源回填失败');await loadCostLedger(key)}finally{button.disabled=false}
}
function proposalAt(key,index){return cm.costLedger.get(key)?.proposals?.[index]||null}
function idempotencyKey(action){return `${action}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2,10)}`}
function setProposalBusy(key,index,busy){document.querySelectorAll(`[data-cm-ledger-domain="${CSS.escape(key)}"][data-proposal-index="${index}"],[data-cm-activation-cancel][data-cm-ledger-domain="${CSS.escape(key)}"][data-proposal-index="${index}"]`).forEach(button=>button.disabled=busy)}
async function decidePricingProposal(key,index,action){
  const row=proposalAt(key,index);if(!row)return;
  const status=String(proposalValue(row,'status','Status')||''),label=action==='approve'?'审批该倍率并在下一整点生效':action==='rollback'?'在下一整点回滚该倍率':'驳回该倍率候选';
	let impact=proposalValue(row,'impact','Impact'),impactRows=proposalValue(impact,'rows','Rows')||[];
	const proposalKey=String(proposalValue(row,'proposal_key','ProposalKey')||'');
	if(action!=='reject'){setProposalBusy(key,index,true);try{const res=await fetch('/channels/cost/proposals/'+encodeURIComponent(proposalKey)+'/impact',{cache:'no-store',headers:{Accept:'application/json'},signal:cm.abort?.signal}),result=await res.json();if(!res.ok)throw new Error(result.error||`HTTP ${res.status}`);if(String(result.status||'')!==status)throw new Error('倍率候选状态已变化，请刷新后重试');impact=result.impact;impactRows=proposalValue(impact,'rows','Rows')||[]}catch(error){if(error.name!=='AbortError')alert(error.message||'读取完整影响范围失败');return}finally{setProposalBusy(key,index,false)}}
	if(action!=='reject'&&!impactRows.length){alert('无法确认本次倍率变更的实际影响范围，已拒绝继续操作。');return}
	const impactText=impactRows.map(item=>{const before=proposalValue(item,'before','Before')||{},after=proposalValue(item,'after','After')||{};return `${proposalValue(before,'group','Group')||'未知分组'}：${proposalValue(before,'multiplier','Multiplier')}× × ${proposalValue(before,'discount_factor','DiscountFactor')} → ${proposalValue(after,'multiplier','Multiplier')}× × ${proposalValue(after,'discount_factor','DiscountFactor')}`}).join('\n');
  const reason=window.prompt(`${label}\n请输入审计原因：`,'已核对上游计价证据');if(!reason?.trim())return;
  if(!window.confirm(`${label}？此操作会写入不可变审计记录。${impactText?`\n\n实际影响 ${impactRows.length} 个服务分组：\n${impactText}`:''}`))return;
  const opKey=proposalKey+':'+action;
  if(!cm.pricingOps.has(opKey))cm.pricingOps.set(opKey,idempotencyKey(action));
  const body={action,expected_status:status,expected_base_version:+proposalValue(row,'base_version','BaseVersion')||0,expected_evidence_digest:String(proposalValue(row,'evidence_digest','EvidenceDigest')||''),idempotency_key:cm.pricingOps.get(opKey),reason:reason.trim()};
  if(action!=='reject')body.effective_from=Math.floor(Date.now()/3600000)*3600+3600;
  setProposalBusy(key,index,true);
  try{const res=await fetch('/channels/cost/proposals/'+encodeURIComponent(proposalKey)+'/decisions',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify(body)}),result=await res.json();if(!res.ok)throw new Error(result.error||`HTTP ${res.status}`);cm.pricingOps.delete(opKey);await loadCostLedger(key)}catch(error){alert(error.message||'倍率审批失败');await loadCostLedger(key)}
}
async function cancelPricingActivation(key,index){
  const row=proposalAt(key,index),activation=row?.activation;if(!activation)return;
  const reason=window.prompt('请输入取消待生效任务的原因：','重新核对上游计价证据');if(!reason?.trim())return;
  if(!window.confirm(`取消 ${shortDateTime(activation.effective_at)} 生效的倍率任务？此操作会保留审计记录。`))return;
  setProposalBusy(key,index,true);
  try{const res=await fetch('/channels/cost/activations/'+encodeURIComponent(activation.activation_id)+'/cancel',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify({reason:reason.trim()})}),result=await res.json();if(!res.ok)throw new Error(result.error||`HTTP ${res.status}`);await loadCostLedger(key)}catch(error){alert(error.message||'取消待生效任务失败');await loadCostLedger(key)}
}
function economicsChannelLine(domain,channelID){
  const item=economicsChannel(domain,channelID);if(!item)return'';
  const totals=item.totals||{},known=!!totals.profit_known;
  return `<small class="cm-channel-economics" title="该渠道在当前查询区间的全分组合计；同一渠道出现在多个服务分组时会重复展示，不参与页面汇总">全渠道：收入 ${economicsMoneyLabel(totals.revenue,totals.revenue_known)} · 修正成本 ${economicsMoneyLabel(totals.corrected_cost,totals.corrected_cost_known)} · 利润 ${economicsMoneyLabel(totals.profit,known)}</small>`;
}
function economicsChart(domain){
  const report=cm.economicsHourly.get(String(domain.key||domain.domain||domain));
  if(!report){return `<div class="cm-economics-chart loading"><span>小时收入/成本曲线将在展开后读取…</span></div>`}
  if(report.error)return `<div class="cm-economics-chart empty"><span>小时曲线暂时无法读取：${esc(report.error)}</span></div>`;
  const item=(report.domains||[])[0],rows=item?.hourly||[];
  if(!rows.length)return'<div class="cm-economics-chart empty"><span>当前区间暂无已发布小时账本。</span></div>';
  const width=760,height=170,left=42,right=12,top=18,bottom=30,from=+report.from,to=+report.to||from+3600;
  const values=[];for(const row of rows){values.push(Number(row.totals?.revenue?.micro_usd||0));if(row.totals?.corrected_cost_known)values.push(Number(row.totals?.corrected_cost?.micro_usd||0))}
  const maxValue=Math.max(1,...values.filter(Number.isFinite));
  const x=ts=>left+Math.max(0,Math.min(1,(+ts-from)/Math.max(3600,to-from)))*(width-left-right);
  const y=value=>top+(1-Math.max(0,Number(value)||0)/maxValue)*(height-top-bottom);
  const segments=(selector)=>{let current=[],result=[];for(const row of rows){const value=selector(row);if(value==null||!Number.isFinite(Number(value))){if(current.length)result.push(current);current=[];continue}if(current.length&&+row.hour_ts-current[current.length-1].ts>3700){result.push(current);current=[]}current.push({ts:+row.hour_ts+1800,value:Number(value)})}if(current.length)result.push(current);return result};
  const polylines=(items,cls)=>items.map(segment=>`<polyline class="${cls}" points="${segment.map(point=>`${x(point.ts).toFixed(1)},${y(point.value).toFixed(1)}`).join(' ')}"></polyline>`).join('');
  const revenue=segments(row=>row.totals?.revenue_known?row.totals?.revenue?.micro_usd:null),cost=segments(row=>row.totals?.corrected_cost_known?row.totals?.corrected_cost?.micro_usd:null);
  const start=shortDateTime(from),end=shortDateTime(to);
  return `<div class="cm-economics-chart"><header><b>1 小时收入 / 修正成本</b><span><i class="revenue"></i>本地净收入 <i class="cost"></i>上游修正成本</span></header><svg viewBox="0 0 ${width} ${height}" role="img" aria-label="小时收入与修正成本曲线"><line x1="${left}" y1="${height-bottom}" x2="${width-right}" y2="${height-bottom}"></line>${polylines(revenue,'revenue')}${polylines(cost,'cost')}<text x="${left}" y="${height-8}">${esc(start)}</text><text text-anchor="end" x="${width-right}" y="${height-8}">${esc(end)}</text></svg></div>`;
}
async function loadEconomicsDomain(key){
  if(!cm.economics?.enabled)return;
  const domain=(cm.report?.domains||[]).find(item=>item.key===key);if(!domain?.domain)return;
  const generation=cm.economicsSeq,seq=(cm.economicsHourlySeq.get(key)||0)+1;cm.economicsHourlySeq.set(key,seq);
  try{
    const res=await fetch('/channels/economics?'+queryString()+'&domain='+encodeURIComponent(domain.domain),{cache:'no-store',headers:{Accept:'application/json'},signal:cm.abort?.signal});
    if(res.status===401){location.href='/login';return}
    const data=await res.json();if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);
    if(generation!==cm.economicsSeq||cm.economicsHourlySeq.get(key)!==seq||!cm.expandedDomains.has(key))return;
    cm.economicsHourly.set(key,data);render();
  }catch(error){
    if(error.name==='AbortError'||generation!==cm.economicsSeq||cm.economicsHourlySeq.get(key)!==seq)return;
    cm.economicsHourly.set(key,{from:0,to:0,domains:[],error:error.message||'小时曲线读取失败'});render();
  }
}
function costValueKnown(value){return window.channelDataStatus.known(value)&&Number(value)>=0}
function verifiedBusinessCost(usage,adjusted){
  return usage?.internal_filter_status==='complete'&&
    (adjusted?usage.business_adjusted_cost_available===true:usage.business_cost_available===true)&&
    costValueKnown(adjusted?usage.business_adjusted_cost_usd:usage.business_cost_usd);
}
// Choose once per visible column. Never sum verified net costs and raw fallbacks.
// Missing legacy status cannot prove that configured internal accounts were excluded.
function upstreamCostBases(domains){
  const usages=domains.filter(d=>d.upstream?.configured||window.channelDataStatus.billView(d).usage.available)
    .map(d=>window.channelDataStatus.billView(d).usage);
  const basis=adjusted=>usages.length&&usages.every(u=>(u.integrity_status||'complete')==='complete'&&verifiedBusinessCost(u,adjusted))?'business':'raw';
  return {cost:basis(false),adjusted:basis(true)};
}
function presentedBusinessCost(usage,adjusted=false,basis='raw'){
  if((usage?.integrity_status||'complete')!=='complete')return {available:false,value:null};
  const business=basis==='business';
  const available=business?verifiedBusinessCost(usage,adjusted):(adjusted?usage?.adjusted_cost_available:usage?.available);
  const value=business?(adjusted?usage.business_adjusted_cost_usd:usage.business_cost_usd):(adjusted?usage?.adjusted_cost_usd:usage?.cost_usd);
  if(available&&costValueKnown(value))return {available:true,value:Number(value),partial:usage?.complete!==true};
  // Display-only raw subtotal: never promote it to verified business cost or
  // feed it into the independent economics/profit publication path.
  const part=adjusted&&!business?adjustedCostBreakdown(usage):null;
  if(part&&part.known_buckets>0&&part.unresolved_buckets>0)return {available:true,value:Number(part.known_cost_usd),partial:true};
  return {available:false,value:null};
}
function adjustedCostBreakdown(usage){
  const part=usage?.adjusted_cost_breakdown;
  if(!usage?.available||(usage.integrity_status||'complete')!=='complete'||!part)return null;
  if(!['complete','missing_history','bucket_boundary_ambiguous'].includes(usage.adjusted_cost_status))return null;
  if(!costValueKnown(part.known_cost_usd)||!costValueKnown(part.unresolved_bill_usd))return null;
  if(!Number.isSafeInteger(part.known_buckets)||part.known_buckets<0||!Number.isSafeInteger(part.unresolved_buckets)||part.unresolved_buckets<0)return null;
  return part;
}
function adjustedCostCoverageNote(usage,basis){
  const view=presentedBusinessCost(usage,true,basis),part=basis==='raw'?adjustedCostBreakdown(usage):null;
  const notes=[];
  if(view.available&&view.partial)notes.push('已知部分，非完整成本');
  if(part?.unresolved_buckets>0)notes.push(`另有账面消费 ${usd(part.unresolved_bill_usd)} 未折算（${usage.adjusted_cost_status==='bucket_boundary_ambiguous'?'含时段内比例变更':'历史比例缺失'}）`);
  if(usage?.available&&usage.complete===false)notes.push('账单时段尚未齐全或未定稿');
  return notes.join(' · ');
}
function adjustedCostSummary(accounts,basis){
  let known=0,complete=0,unresolvedBill=0,unresolvedAccounts=0;
  for(const domain of accounts){
    const usage=domain.upstream_usage||{},view=presentedBusinessCost(usage,true,basis);
    if(view.available){known++;if(!view.partial)complete++}
    const part=basis==='raw'?adjustedCostBreakdown(usage):null;
    if(part?.unresolved_buckets>0){unresolvedAccounts++;unresolvedBill+=Number(part.unresolved_bill_usd)}
  }
  const partial=known>0&&complete<accounts.length;
  const notes=[`可显示 ${known}/${accounts.length} 个账户 · 完整 ${complete}/${accounts.length} 个账户`];
  if(partial)notes.push('已知部分，非完整成本');
  if(unresolvedAccounts)notes.push(`${unresolvedAccounts} 个账户另有账面消费 ${usd(unresolvedBill)} 未折算`);
  return notes.join(' · ');
}
function upstreamCostNote(usage,basis,adjusted=false){
  if(basis==='business')return '已扣配置内部账号；不代表全部测试成本已排除';
  const included=adjusted?'含内部测试成本':'含内部测试用量';
  const status=usage?.internal_filter_status;
  return included+(status==='complete'?' · 统一账单口径':status==='not_configured'?' · 未配置内部账号':status==='outside_closure'?' · 未纳入成本闭环，无法扣除':
    status==='inconsistent'?' · 内部扣除核验异常':status?' · 内部扣除尚未核验':' · 核验状态待确认');
}
// 停止使用原因：与后端 retirementReasonCodes 一致（顺序即显示顺序）。
const RETIRE_REASONS=[['no_recharge','无法充值'],['degraded','降智'],['unstable','不稳定'],['slow','耗时高'],['token_inflation','token虚报'],['other','其他']];
const RETIRE_NOTE_MAX=100;
function retiringReasonText(domain){
	const codes=Array.isArray(domain?.retiring_reasons)?domain.retiring_reasons:[];
	return RETIRE_REASONS.filter(([code])=>codes.includes(code)).map(([code,label])=>code==='other'&&domain.retiring_reason_note?`其他：${domain.retiring_reason_note}`:label).join('、');
}
// Ask which reasons apply. Resolves {reasons,note} or null when cancelled.
// Tests replace cm.reasonPicker; the page uses a native <dialog>.
function askRetirementReasons(domain){
	if(typeof cm.reasonPicker==='function')return cm.reasonPicker(domain);
	return new Promise(resolve=>{
		let dialog=document.getElementById('cmRetireDialog');
		if(!dialog){
			dialog=document.createElement('dialog');
			dialog.id='cmRetireDialog';dialog.className='cm-retire-dialog';dialog.setAttribute('aria-labelledby','cmRetireTitle');
			dialog.innerHTML=`<form method="dialog" class="cm-retire-form"><h3 id="cmRetireTitle">标记停止使用</h3>
<p class="cm-retire-domain" id="cmRetireDomain"></p>
<p class="cm-retire-hint">渠道仍可承接现有小流量，余额和账单继续同步，但不再发送低余额充值提醒。</p>
<fieldset><legend>停止使用原因（可多选）</legend><div class="cm-retire-options">${RETIRE_REASONS.map(([code,label])=>`<label><input type="checkbox" name="reason" value="${code}"><span>${esc(label)}</span></label>`).join('')}</div>
<input type="text" class="cm-retire-note" id="cmRetireNote" maxlength="${RETIRE_NOTE_MAX}" placeholder="请填写其他原因（${RETIRE_NOTE_MAX} 字以内）" hidden></fieldset>
<p class="cm-retire-error" id="cmRetireError" role="alert"></p>
<div class="cm-retire-actions"><button type="button" value="cancel" id="cmRetireCancel">取消</button><button type="submit" value="ok" class="primary">确认标记</button></div></form>`;
			document.body.appendChild(dialog);
			dialog.addEventListener('input',()=>{dialog.querySelector('#cmRetireError').textContent=''});
			dialog.addEventListener('change',e=>{dialog.querySelector('#cmRetireError').textContent='';if(e.target.name==='reason'&&e.target.value==='other'){const note=dialog.querySelector('#cmRetireNote');note.hidden=!e.target.checked;if(e.target.checked)note.focus()}});
		}
		const form=dialog.querySelector('form'),note=dialog.querySelector('#cmRetireNote'),error=dialog.querySelector('#cmRetireError');
		dialog.querySelector('#cmRetireDomain').textContent=domain.domain;
		form.querySelectorAll('input[name=reason]').forEach(box=>{box.checked=false});
		note.value='';note.hidden=true;error.textContent='';
		let done=false;
		const finish=value=>{if(done)return;done=true;form.removeEventListener('submit',onSubmit);dialog.removeEventListener('close',onClose);dialog.querySelector('#cmRetireCancel').removeEventListener('click',onCancel);if(dialog.open)dialog.close();resolve(value)};
		const onSubmit=e=>{
			e.preventDefault();
			const reasons=[...form.querySelectorAll('input[name=reason]:checked')].map(box=>box.value);
			const text=note.value.trim();
			if(!reasons.length){error.textContent='请至少选择一个原因';return}
			if(reasons.includes('other')&&!text){error.textContent='选择“其他”时请填写原因';note.focus();return}
			finish({reasons,note:reasons.includes('other')?text:''});
		};
		const onCancel=()=>finish(null),onClose=()=>finish(null);
		form.addEventListener('submit',onSubmit);dialog.addEventListener('close',onClose);dialog.querySelector('#cmRetireCancel').addEventListener('click',onCancel);
		dialog.showModal();
		const first=form.querySelector('input[name=reason]');if(first)first.focus();
	});
}
async function setDomainRetiring(key,button){
	const domain=(cm.report?.domains||[]).find(item=>item.key===key);
	if(!domain||!cm.report?.finance?.can_edit)return;
	const next=!domain.retiring;
	let picked={reasons:[],note:''};
	if(next){
		picked=await askRetirementReasons(domain);
		if(!picked)return;
	}else if(!window.confirm(`取消 ${domain.domain} 的“停止使用”标记？取消后将重新纳入低余额充值提醒。`))return;
	button.disabled=true;
	try{
		const res=await fetch('/channels/upstream/retirement',{method:'POST',cache:'no-store',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify({domain:domain.domain,retiring:next,expected_retiring:!!domain.retiring,reasons:picked.reasons,reason_note:picked.note})});
		if(res.status===401){location.href='/login';return}
		const result=await res.json();
		if(!res.ok)throw new Error(result.error||`HTTP ${res.status}`);
		domain.retiring=!!result.retiring;
		domain.retiring_updated_at=+result.updated_at||0;
		domain.retiring_reasons=Array.isArray(result.reasons)?result.reasons:[];
		domain.retiring_reason_note=result.reason_note||'';
		render();
	}catch(error){alert(error.message||'保存停止使用标记失败');await loadReport({quiet:true})}
	finally{button.disabled=false}
}
// Problems an operator should act on, judged on the full (unfiltered) report
// domain. Retired or fully manually disabled upstreams are intentional and
// never listed. Levels: bad = act now, warn = check soon.
function runwayShort(days){return days<1?`${Math.max(0,days*24).toFixed(0)} 小时`:`${days.toFixed(1)} 天`}
function domainChannelStates(domain){
  const channels=(domain?.vendors||[]).flatMap(v=>v.channels||[]).filter(ch=>ch.current);
  return {enabled:channels.filter(ch=>+ch.status===1).length,auto:channels.filter(ch=>+ch.status===3).length,
    manual:channels.filter(ch=>+ch.status!==1&&+ch.status!==3).length};
}
function domainIssues(domain){
  const source=reportDomain(domain?.key)||domain;
  if(!source||source.retiring===true||source.manually_disabled||source.key==='special:unconfigured')return [];
  const issues=[],up=source.upstream||{},states=domainChannelStates(source);
  const hkCurrent=(source.hk_channels||[]).filter(ch=>ch.current),hkAuto=hkCurrent.filter(ch=>+ch.status===3).length;
  if(states.auto)issues.push({level:'bad',label:`${states.auto} 个渠道自动禁用`});
  if(hkAuto)issues.push({level:'bad',label:`香港站 ${hkAuto} 个渠道自动禁用`});
  if(up.configured){
    const a=up.assessment||{},days=Number(a.estimated_runway_days);
    if(a.available&&a.status==='critical')issues.push({level:'bad',label:'余额已用尽'});
    else if(a.available&&a.status==='warning'&&Number.isFinite(days))issues.push({level:'bad',label:`余额约 ${runwayShort(days)}`,runway:days});
    else if(a.available&&a.status==='healthy'&&Number.isFinite(days)&&days<2)issues.push({level:'warn',label:`余额约 ${runwayShort(days)}`,runway:days});
    if(up.enabled!==false){
      const phase=up.balance_effective_status||up.status;
      if(phase==='error')issues.push({level:'warn',label:'余额同步失败'});
      else if(phase==='reconnect')issues.push({level:'warn',label:'余额同步需重新连接'});
      const usage=up.usage_effective_status||up.usage_tail_phase||up.usage_status;
      if(up.usage_sync_enabled!==false&&(usage==='error'||usage==='reconnect'))issues.push({level:'warn',label:usage==='error'?'消费同步失败':'消费同步需重新连接'});
      else if(up.usage_sync_enabled!==false&&usage==='stale')issues.push({level:'warn',label:'消费同步延迟'});
    }
  }else if(source.key!=='hk:unmatched'&&hkCurrent.some(ch=>+ch.status===1))issues.push({level:'warn',label:'余额未接入'});
  else if(states.enabled>0&&source.configured&&(+domain?.usage?.requests||0)>0)issues.push({level:'warn',label:'未配置上游账户'});
  return issues;
}
function issueBadges(issues){
  return issues.map(issue=>`<span class="cm-issue ${issue.level}">${esc(issue.label)}</span>`).join('');
}
function attentionPanel(domains){
  const rows=domains.map(domain=>({domain,issues:domainIssues(domain)})).filter(row=>row.issues.length);
  const severity=row=>row.issues.some(i=>i.level==='bad')?0:1;
  const runway=row=>Math.min(...row.issues.map(i=>Number.isFinite(i.runway)?i.runway:Infinity));
  rows.sort((a,b)=>severity(a)-severity(b)||runway(a)-runway(b)||metric(b.domain.usage)-metric(a.domain.usage)||compareNames(a.domain.domain,b.domain.domain));
  if(!rows.length)return '<section class="cm-attention clear"><b>需要处理</b><span>当前列表中没有余额不足、同步异常或被自动禁用的上游。</span></section>';
  return `<section class="cm-attention" aria-label="需要处理的上游"><header><b>需要处理</b><span>${nfmt(rows.length)} 个上游 · 点击定位到对应卡片</span></header><ul>${rows.map(row=>`<li><button type="button" data-cm-attention="${esc(row.domain.key)}"><b>${esc(row.domain.domain)}</b><span class="cm-issue-list">${issueBadges(row.issues)}</span><em>查看</em></button></li>`).join('')}</ul></section>`;
}
function focusDomainCard(key){
  if(!key)return;
  cm.expandedDomains.add(key);render();loadEconomicsDomain(key);
  const cards=document.querySelectorAll?document.querySelectorAll('[data-cm-card]'):[];
  const card=Array.from(cards||[]).find(el=>el.dataset?.cmCard===key);
  if(card?.scrollIntoView)card.scrollIntoView({block:'start',behavior:'smooth'});
}
function domainCard(domain,index,total,filtered,costBases=upstreamCostBases([domain])){
  const channels=domain.vendors.flatMap(v=>v.channels),enabled=channels.filter(ch=>ch.current&&+ch.status===1).length;
  const autoDisabled=channels.filter(ch=>ch.current&&+ch.status===3).length,manualDisabled=channels.filter(ch=>ch.current&&+ch.status!==1&&+ch.status!==3).length;
  const channelStateText=`${channels.length} 个实际渠道 · ${enabled} 个启用${autoDisabled?` · <span class="cm-auto-disabled">${autoDisabled} 个自动禁用</span>`:''}${manualDisabled?` · ${manualDisabled} 个手动停用`:''}`;
  const issues=domainIssues(domain);
  const groups=domainServiceGroups(domain);
  const sites=hkOn()?domainSites(domain):null,shared=!!sites&&sites.main&&sites.hk,hkCard=!domain.vendors.length&&domain.hk_channels?.length>0;
  const ownUsage=hkCard?domain.usageHK:domain.usage;if(hkCard)total=total.hk||zero();
  const siteTags=sites?`${sites.main?siteTag('main'):''}${sites.hk?siteTag('hk'):''}`:'';
  const hkList=domain.hk_channels||[],hkEnabled=hkList.filter(ch=>ch.current&&+ch.status===1).length;
  const stateText=!hkList.length?channelStateText:`${channels.length?`主站 ${channelStateText} · `:''}香港站 ${hkList.length} 个渠道${hkList.some(ch=>+ch.status===-1)?'':` · ${hkEnabled} 个启用`}`;
  const hkGroupCount=new Set(hkList.flatMap(ch=>(ch.groups||[]).map(g=>g.name))).size;
  const sharedNote=shared?'<em class="cm-domain-metric-note neutral">两站共用，含香港站消耗</em>':'';
  const open=cm.expandedDomains.has(domain.key),share=metric(total)>0?metric(ownUsage)/metric(total)*100:0;
  const disabledBadge=domain.manually_disabled?'<span class="cm-upstream-disabled">已禁用</span>':'';
	const retiringReasons=domain.retiring?retiringReasonText(domain):'';
	const retiringBadge=domain.retiring?'<span class="cm-upstream-retiring" title="余额继续自然消耗；不再提醒充值，不改变渠道状态或路由">停止使用</span>'+(retiringReasons?`<span class="cm-upstream-retiring-reasons" title="停止使用原因：${esc(retiringReasons)}">${esc(retiringReasons)}</span>`:''):'';
  const rates=domain.rate_config||{},rateConfigured=+rates.configured_channels||0,rateManaged=Number.isFinite(+rates.managed_channels)?+rates.managed_channels:(+rates.enabled_channels||0);
  const financeLabel=rateManaged>0&&rates.complete?`在用渠道倍率已配置 · ${rateConfigured}/${rateManaged}`:`在用渠道倍率待配置 · ${rateConfigured}/${rateManaged}`;
  const billView=window.channelDataStatus.billView(domain),upstreamUsage=billView.usage;
  const billRangeNote=window.channelDataStatus.billRangeNote(billView.daily)||(upstreamUsage.provisional?'截至 '+shortDateTime(upstreamUsage.data_until)+(domain.upstream?.provider==='openox'?' · 上游估算待结算':' · 日账单待核对'):'');
  const billSyncNote=window.channelDataStatus.billSyncNote(domain);
  const billSyncHint=billSyncNote?`<em class="cm-domain-metric-note neutral cm-bill-sync-note">${esc(billSyncNote)}</em>`:'';
  // 上游日志只按账户（归并主域名）汇总；没有可靠的远端渠道 ID 映射时，
  // 绝不能伪装成某一条本地渠道的上游账单。
  const upstreamBalance=window.channelDataStatus.known(domain.upstream?.balance_usd)?usd(domain.upstream.balance_usd):'—';
  const balanceNote=domain.upstream?.configured?window.channelDataStatus.balanceSnapshot(domain.upstream).note:'';
  const balanceHint=balanceNote?`<em class="cm-domain-metric-note neutral cm-balance-sync-note">${esc(balanceNote)}</em>`:'';
  const upstreamRunwayView=upstreamRunway(domain.upstream);
	const upstreamIntegrity=upstreamUsage.integrity_status||'complete',upstreamTrusted=upstreamIntegrity==='complete';
	const upstreamCostView=presentedBusinessCost(upstreamUsage,false,costBases.cost),adjustedCostView=presentedBusinessCost(upstreamUsage,true,costBases.adjusted);
	const upstreamSpend=upstreamCostView.available&&upstreamTrusted?usd(upstreamCostView.value):'—';
	const observedRatio=Number(upstreamUsage.recharge_ratio),ratio=Number.isFinite(observedRatio)&&observedRatio>0?observedRatio:0;
	let ratioLabel=domain.upstream?.provider==='openox'?'订阅成本待分摊，暂不折算现金成本':'';
	if(adjustedCostView.available)ratioLabel=upstreamCostView.available&&upstreamCostView.value===0&&adjustedCostView.value===0?'已核验零消费':adjustedCostView.partial?'已知时段按历史充值比例修正':upstreamUsage.recharge_ratio_varies?'按历史充值比例版本修正':ratio>0?`到账/支付 ${ratio.toLocaleString(undefined,{maximumFractionDigits:4})}×`:'按历史充值比例修正';
	const adjustedSpend=upstreamTrusted&&adjustedCostView.available?usd(adjustedCostView.value):'—';
	const internalNote=upstreamCostNote(upstreamUsage,costBases.cost);
  const upstreamSpendLabel=domain.upstream?.provider==='openox'?'账面用量（含订阅抵扣）':(billView.daily?'所涉自然日':upstreamUsage.granularity==='day'?'自然日':'区间')+(costBases.cost==='business'?'上游消费':'上游账单消费');
  const upstreamMetrics=domain.upstream?.configured||upstreamUsage.available?`
    <span class="cm-domain-upstream-spend" title="${esc(['金额按上游账户（主域名）汇总，不拆分到筛选的渠道或分组',billRangeNote,internalNote].filter(Boolean).join('；'))}"><small>${upstreamSpendLabel}</small><b>${upstreamSpend}</b>${sharedNote}${billSyncHint}${billRangeNote?`<em class="cm-domain-metric-note neutral">${esc(billRangeNote)}</em>`:''}</span>
    <span class="cm-domain-upstream-adjusted" title="${esc(['修正成本 = 账面消费 × 历史充值支付 ÷ 历史充值到账',ratioLabel,upstreamCostNote(upstreamUsage,costBases.adjusted,true),billRangeNote].filter(Boolean).join('；'))}"><small>上游修正成本</small><b>${adjustedSpend}</b>${billSyncHint}${adjustedCostCoverageNote(upstreamUsage,costBases.adjusted)?`<em class="cm-domain-metric-note neutral">${esc(adjustedCostCoverageNote(upstreamUsage,costBases.adjusted))}${billView.daily?' · 同左侧账单范围':''}</em>`:''}</span>
    <span class="cm-domain-upstream-balance"><small>上游当前余额</small><b>${upstreamBalance}</b>${shared?'<em class="cm-domain-metric-note neutral">两站共用</em>':''}${balanceHint}${domain.retiring?'<em class="cm-domain-metric-note retiring">不再充值 · 余量消耗中</em>':''}<em class="cm-domain-metric-note ${upstreamRunwayView.cls}" title="${esc(upstreamRunwayView.title)}">${esc(upstreamRunwayView.text)}</em>${upstreamRunwayView.basis?`<em class="cm-domain-metric-note neutral">${esc(upstreamRunwayView.basis)}</em>`:''}</span>`:'';
  const financeButton=cm.report?.finance?.can_edit&&domain.configured?`<button type="button" class="cm-finance-open" data-cm-finance="${esc(domain.key)}">倍率配置</button>`:'';
  const upstreamButton=cm.report?.finance?.can_edit&&domain.configured?`<button type="button" class="cm-upstream-open" data-cm-upstream="${esc(domain.key)}">账户配置</button>`:'';
	const retiringButton=cm.report?.finance?.can_edit&&domain.configured?`<button type="button" class="cm-retiring-toggle${domain.retiring?' active':''}" aria-pressed="${domain.retiring?'true':'false'}" data-cm-retiring="${esc(domain.key)}">${domain.retiring?'取消停止使用':'标记停止使用'}</button>`:'';
  return `<article class="cm-domain-card${open?' open':''}${domain.manually_disabled?' manually-disabled':''}${issues.some(i=>i.level==='bad')?' has-issue':''}" data-cm-card="${esc(domain.key)}"><div class="cm-domain-head" role="button" tabindex="0" data-cm-domain-toggle="${esc(domain.key)}">
    <span class="cm-rank">${String(index+1).padStart(2,'0')}</span>
    <div class="cm-domain-identity"><span class="cm-domain-icon">${domain.configured?'◎':'—'}</span><div><b>${siteTags}${esc(domain.domain)}${disabledBadge}${retiringBadge}${issueBadges(issues)}</b><small>${stateText} · ${groups.length+hkGroupCount} 个服务分组</small><div class="cm-domain-config">${domain.hk_only?'':`<div class="cm-domain-finance"><span class="${domain.finance?.configured?'ready':'pending'}">${esc(financeLabel)}</span>${financeButton}</div>`}<div class="cm-domain-upstream">${upstreamSummary(domain.upstream,!!sites?.hk)}${upstreamButton}${retiringButton}</div></div></div></div>
	<div class="cm-share"><div><b>${metric(total)>0?share.toFixed(1)+'%':'—'}</b><small>${(hkCard?'香港站':filtered?'筛选内':hkOn()?'主站':'全站')+esc(metricLabel())}</small></div><i><em style="width:${Math.max(share&&2,share)}%"></em></i></div>
	<div class="cm-domain-metrics"><span class="cm-domain-requests"><small>渠道请求数</small>${siteMetric(domain,'requests',nfmt)}</span><span class="cm-domain-tokens"><small>Tokens</small>${siteMetric(domain,'tokens',compact)}</span><span class="cm-domain-user-spend" title="当前查询区间的用户消费金额"><small>用户侧消费</small>${siteMetric(domain,'cost_usd',usd)}</span>${upstreamMetrics}</div>
    <span class="cm-chevron">${open?'−':'+'}</span>
  </div>${open?`<div class="cm-domain-body">${domain.hk_only?'':`${economicsStrip(domain)}${window.channelPricingObservations?.render(domain,cm.report?.finance?.can_edit)||''}${costLedgerPanel(domain)}`}${groups.map((group,index)=>groupSection(domain,group,index,domain.usage)).join('')}${hkGroupSections(domain)}</div>`:''}</article>`;
}

function filtersActive(){return !!(cm.filters.search||cm.filters.domain||cm.filters.group||cm.filters.status||cm.filters.site)}
function upstreamAccountScopeComparable(){return !(cm.filters.search||cm.filters.group||cm.filters.status||cm.filters.site)}
function upstreamAggregateLabel(rows,adjusted,basis){
  // 小时/自然日是上游源账单的采集粒度，不是两种货币或销售单位。
  // 后端已按同一查询区间为每个账户返回 cost_usd；顶部只展示这些
  // 账户的单一金额合计。数据不完整由覆盖说明明示，不再把金额拆成两个。
  return rows.length?usd(rows.reduce((total,domain)=>{
    const usage=domain.upstream_usage||{};
    const value=presentedBusinessCost(usage,adjusted,basis).value;
    return total+(+value||0);
  },0)):'—';
}
function freshness(meta){
  const coverage=meta?.data_coverage||{},hasCoverage=typeof coverage.complete==='boolean',expected=+coverage.expected_hours||0,completed=+coverage.completed_hours||0,missing=+coverage.missing_hours||0;
  if(hasCoverage&&!coverage.complete&&!coverage.latest_hour_pending){
    return `<span class="cm-fresh-state warning"><i></i>小时数据待补 · ${(+coverage.percent||0).toFixed(1)}%</span><small>${nfmt(missing)} 个历史小时未完成，当前统计可能偏低</small>`;
  }
  const todayStart=Date.parse(cstDate(Date.now()/1000)+'T00:00:00+08:00')/1000;
  const historical=meta?.to_ts?meta.to_ts<=todayStart:meta?.to&&meta.to<cstDate(Date.now()/1000);
  if(historical)return `<span class="cm-fresh-state neutral"><i></i>区间数据截至 ${esc(shortDateTime(meta.data_until))}</span><small>历史区间 · 小时汇总</small>`;
  const until=+meta?.latest_data_until||+meta?.data_until||0;
  if(!until)return '<span class="cm-fresh-state stale"><i></i>暂无小时汇总数据</span><small>等待本地采集器生成汇总</small>';
  const ageSec=Math.max(0,Date.now()/1000-until),state=ageSec<=7200?'normal':ageSec<=10800?'warning':'stale';
  const label=state==='normal'?'正常':state==='warning'?'存在延迟':'采集可能中断';
  const detail=hasCoverage&&coverage.latest_hour_pending?`最新完整小时汇总中 · ${nfmt(completed)}/${nfmt(expected)} 小时`:state==='normal'?'正常延迟不超过约 2 小时':'请核对本地采集器状态';
  return `<span class="cm-fresh-state ${state}"><i></i>小时汇总 · ${label} · 截至 ${esc(shortDateTime(until))}</span><small>${detail}</small>`;
}

function financeNumber(id){
  const value=Number($(id)?.value);
  return Number.isFinite(value)&&value>0?value:null;
}
function financeGroupInput(index,side){
  const el=document.querySelector(`[data-cm-finance-input="${side}"][data-cm-finance-index="${index}"]`);
  if(!el||el.value.trim()==='')return null;
  const value=Number(el.value);
  return Number.isFinite(value)&&value>0?value:null;
}
function financeGroupBusinessIncluded(index){
  const el=document.querySelector(`[data-cm-finance-business][data-cm-finance-index="${index}"]`);
  return el?el.checked:true;
}
function showFinanceMessage(message,error=false){
  tokenFinanceNotice=false;
  const el=$('cmFinanceMessage');if(!el)return;
  el.textContent=message||'';el.classList.toggle('error',!!error);
}
function renderFinanceRows(){
  const rows=cm.financeGroups||[];
  if(cm.financeMode!=='site'){$('cmFinanceGroupRows').innerHTML='';return}
  $('cmFinanceGroupRows').innerHTML=rows.map((row,index)=>{
    const site=row.site_configured?row.site_multiplier:'';
    const source=Number.isFinite(+row.source_multiplier)&&(+row.source_multiplier)>0?`${(+row.source_multiplier).toFixed(2)}×`:'—';
    return `<div class="cm-finance-group-row" data-cm-finance-row="${index}">
      <b class="cm-finance-group-name" title="${esc(row.name)}">${esc(row.name)}</b>
      <span class="cm-finance-source-rate">${source}</span>
      <input type="number" min="0.000001" step="0.0001" inputmode="decimal" value="${site}" data-cm-finance-input="site" data-cm-finance-index="${index}" aria-label="${esc(row.name)} 我方倍率">
      <label class="cm-finance-business-toggle"><input type="checkbox" data-cm-finance-business data-cm-finance-index="${index}" ${row.business_included!==false?'checked':''}><span>计入用户侧消费</span></label>
    </div>`;
  }).join('')||'<div class="cm-no-groups">尚未同步 NewAPI 分组，请点击“一键同步 NewAPI 分组”。</div>';
  refreshFinancePreview();
}
function refreshFinancePreview(){
  if(cm.financeMode==='site'){
    const complete=(cm.financeGroups||[]).filter((_,index)=>financeGroupInput(index,'site')!=null).length;
    const included=(cm.financeGroups||[]).filter((_,index)=>financeGroupBusinessIncluded(index)).length;
    if($('cmFinanceConfiguredCount'))$('cmFinanceConfiguredCount').textContent=`${complete}/${cm.financeGroups.length} 个分组已配置 · ${included} 个计入统计`;
  }
}
function financeChannelGroups(channel){
  const groups=new Map();
  (channel.groups||[]).forEach(group=>groups.set(group.name,group));
  (channel.configured_groups||[]).forEach(name=>{if(name&&!groups.has(name))groups.set(name,{name,usage:zero(),finance:{}})});
  return [...groups.values()].sort((a,b)=>String(a.name).localeCompare(String(b.name),'zh-CN'));
}
function channelStatusRank(channel){
  if(!channel.current)return 2;
  return +channel.status===1?0:1;
}
function renderFinanceChannelRows(){
  const target=$('cmFinanceDomainChannelRows');if(!target)return;
  const channels=cm.financeChannels||[];
  if(!channels.length){target.innerHTML='<div class="cm-no-groups">该主域名当前没有可配置的实际渠道</div>';return}
  target.innerHTML=channels.map(channel=>{
    // 渠道级配置独立于报表日期和统计分组。仅旧版域名分组配置沿用原回退。
    const saved=channel.saved_rate;
    const configured=saved
      ? [{...saved,upstream_configured:!saved.conflict,upstream_conflict:saved.conflict}]
      : financeChannelGroups(channel).map(group=>group.finance||{}).filter(finance=>finance.upstream_configured);
    const first=configured[0]||{};
    const conflict=configured.some(finance=>finance.upstream_conflict||finance.upstream_group_name!==first.upstream_group_name||finance.upstream_multiplier!==first.upstream_multiplier||finance.upstream_discount_factor!==first.upstream_discount_factor);
    const upstreamGroupName=configured.find(finance=>String(finance.upstream_group_name||'').trim())?.upstream_group_name||'';
    const multiplier=conflict?'':(first.upstream_configured?first.upstream_multiplier:'');
    const discount=conflict?'':(first.upstream_configured?(first.upstream_discount_factor||1):'');
    const state=conflict?'<small class="cm-finance-channel-warning">历史配置不一致，请重新确认</small>':
      saved?.previous_groups_only?'<small class="cm-finance-channel-warning">服务分组已变更，当前显示原配置</small><label class="cm-rate-reapply"><input type="checkbox" data-cm-rate-reapply>将此配置应用到当前分组</label>':'';
    return `<article class="cm-finance-domain-channel"><div class="cm-finance-domain-channel-name"><b>#${esc(channel.id)} ${esc(channel.name)}</b>${state}<button type="button" class="cm-token-open" data-cm-token-open="${esc(channel.id)}" aria-expanded="false">上游令牌 ID（可选）</button></div><div class="cm-finance-channel-status">${statusLabel(channel)}</div><label class="cm-finance-upstream-group"><input type="text" maxlength="128" value="${esc(upstreamGroupName)}" data-cm-domain-rate="group-name" data-channel-id="${esc(channel.id)}" aria-label="#${esc(channel.id)} 上游分组名" placeholder="填写上游对应分组"></label><label><input type="number" min="0.000001" step="0.0001" inputmode="decimal" value="${multiplier}" data-cm-domain-rate="multiplier" data-channel-id="${esc(channel.id)}" aria-label="#${esc(channel.id)} 上游基础倍率"></label><label><input type="number" min="0.000001" step="0.0001" inputmode="decimal" value="${discount}" data-cm-domain-rate="discount" data-channel-id="${esc(channel.id)}" aria-label="#${esc(channel.id)} 上游折扣系数"></label><div class="cm-token-panel" data-cm-token-panel="${esc(channel.id)}" hidden></div></article>`;
  }).join('');
  target.insertAdjacentHTML('afterbegin','<div class="cm-finance-domain-channel-head"><span>渠道</span><span>状态</span><span>上游分组名</span><span>上游基础倍率</span><span>上游折扣系数</span></div>');
}
function canonicalTokenInput(value){
  const raw=String(value??'').trim();if(!raw)return '';
  if(!/^[0-9]{1,19}$/.test(raw))throw Error('请填写正整数令牌 ID，不是令牌名称、渠道 ID 或 API Key。');
  const id=raw.replace(/^0+/,'');
  if(!id||id.length>19||(id.length===19&&id>'9223372036854775807'))throw Error('令牌 ID 超出有效范围。');
  return id; // Never convert an ID to Number: values above 2^53 must survive.
}
function tokenEditorCurrent(panel,state){return panel?.isConnected&&tokenEditors.get(panel)===state&&cm.financeMode==='domain'&&cm.financeDomain?.domain===state.domain}
function tokenEditorDirty(panel,state){return !!state.config&&String(panel.querySelector('[data-cm-token-id]')?.value??'').trim()!==state.config.upstream_token_id}
function showTokenFinanceNotice(message){showFinanceMessage(message,true);tokenFinanceNotice=true}
function clearResolvedTokenFinanceNotice(){
  if(!tokenFinanceNotice||financeSubmissionPending())return;
  if([...tokenEditors].some(([p,s])=>tokenEditorCurrent(p,s)&&(s.busy||tokenEditorDirty(p,s))))return;
  showFinanceMessage('');
}
function tokenEditorHasPending(discard){
  const active=[...tokenEditors].filter(([p,s])=>tokenEditorCurrent(p,s));
  if(active.some(([,s])=>s.busy)){showTokenFinanceNotice('令牌配置请求正在处理，请等待结果后再关闭或保存倍率。');return true}
  if(active.some(([p,s])=>tokenEditorDirty(p,s))){
    if(discard)return !window.confirm('尚有未保存的令牌 ID，关闭将放弃这些输入。已单独保存的令牌配置不会撤销。');
    showTokenFinanceNotice('请先单独保存令牌配置，或点击“放弃输入”；倍率保存不包含令牌 ID。');return true;
  }
  return false;
}
function financeSubmissionPending(){return !!($('cmFinanceSave')?.disabled||$('cmFinanceSyncGroups')?.disabled)}
function financeDialogCanLeave(){
  if(financeSubmissionPending()){showFinanceMessage('倍率配置请求正在处理，请等待结果后再关闭或切换。',true);return false}
  return !tokenEditorHasPending(true);
}
function tokenEditorMessage(panel,text,error=false){const el=panel.querySelector('[data-cm-token-message]');if(el){el.textContent=text;el.classList.toggle('error',error)}}
function tokenProcessingText(c){
  if(!c.upstream_token_id)return '未配置，继续使用原统计方式；此前确认的历史归属仍保留。';
  if(c.state==='unsupported')return '该上游暂不支持令牌证据核验，不会启用按令牌拆分。';
  const p=c.processing,labels={pending:'已保存，等待核验当前配置。',scheduled:'归属已核验，等待生效时间。',active:'当前令牌归属已生效。',shared:'当前令牌按共享来源归属，不能作为各渠道独立成本重复计算。',disabled:'已保存；当前未开启该账户的令牌归属处理。',unavailable:'已保存；处理状态暂不可用，请稍后重新读取。'};
  let text=labels[p?.status]||'已保存；请重新读取确认处理状态，不能据此判断是否已启用拆分。';
  if(['scheduled','active','shared'].includes(p?.status)){
    if(Number.isSafeInteger(p.effective_at)&&p.effective_at>0&&p.effective_at<253402300800)text+=` 生效时间：${new Date(p.effective_at*1000).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false})}（北京时间）。`;
    text+='归属生效不代表账单数据已补齐，请以报表覆盖状态为准。';
  }
  if(p?.check_status==='waiting_evidence')text+='后台等待完整的令牌证据。';
  if(p?.check_status==='running')text+='后台正在核验。';
  if(p?.check_status==='retry')text+='上次核验未完成，后台将限频重试。';
  return text;
}
function tokenRecoveryText(c){
  if(!c.upstream_token_id||c.state==='unsupported'||c.provider!=='sub2api')return '';
  const recovery=c.processing?.recovery,recoveryLabels={pending:'等待后台安排或重新核验。',disabled:'当前未开启自动补扫。',running:'后台正在处理。',reconnect:'鉴权失败，已暂停；请在账户配置重新授权，后台随后复核。',retry:'上次未完成，后台限频重试。',paging:'分页补扫中。',waiting_second_scan:'等待第二轮独立核验。',waiting_legacy:'等待原账单采集完成。',observed:'该日扫描已核验，不代表全部历史或金额已补齐。',unavailable:'状态暂不可用，请稍后重新读取。'};
  let text='';
  if(recovery){
    text='账户令牌证据补扫：'+(recoveryLabels[recovery.status]||'状态暂不可用，请稍后重新读取。');
    if(Number.isSafeInteger(recovery.day_ts)&&recovery.day_ts>0&&recovery.day_ts<253402300800)text+=` 对应日期：${cstDate(recovery.day_ts)}（北京时间）。`;
    if(['retry','paging','waiting_second_scan','waiting_legacy'].includes(recovery.status)&&Number.isSafeInteger(recovery.retry_at)&&recovery.retry_at>0&&recovery.retry_at<253402300800)text+=` 最早继续检查：${new Date(recovery.retry_at*1000).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false})}（以后台调度为准）。`;
  }
  return text;
}
function tokenEditorForm(panel,state){
  const c=state.config,unsupported=c.state==='unsupported';
  const shared=Array.isArray(c.shared_channel_ids)&&c.shared_channel_ids.length>1?`同一令牌还被多个渠道配置：${c.shared_channel_ids.map(id=>'#'+id).join('、')}。不得重复计入消费，实际处理状态以上方核验结果为准。`:'';
  panel.innerHTML=`<div class="cm-token-editor"><label>上游令牌 ID（可选）<input type="text" inputmode="numeric" maxlength="19" autocomplete="off" spellcheck="false" data-cm-token-id aria-label="#${esc(state.channelID)} 上游令牌 ID" value="${esc(c.upstream_token_id)}" placeholder="例如 575；不要填写 API Key"></label><button type="button" data-cm-token-action="save">保存令牌配置</button><button type="button" data-cm-token-action="discard">放弃输入</button><button type="button" data-cm-token-action="load">重新读取</button></div>
    <p>此项单独保存，不修改上游或倍率；留空沿用原统计方式。保存后由后台核验证据并按生效时间处理；保存本身不重算历史账单。</p>
    <p>${esc(tokenProcessingText(c))}</p>
    ${tokenRecoveryText(c)?`<p>${esc(tokenRecoveryText(c))}</p>`:''}
    ${shared?`<p class="cm-token-warning">${esc(shared)}</p>`:''}
    ${!unsupported&&c.provider==='sub2api'?`<div class="cm-token-check"><label>核验日期（北京时间）<input type="date" data-cm-token-day value="${cstDate(Math.floor(Date.now()/1000)-86400)}" aria-label="#${esc(state.channelID)} 令牌核验日期"></label><button type="button" data-cm-token-action="check">检查本地证据</button></div>`:''}
    <p data-cm-token-message role="status" aria-live="polite"></p>`;
}
function tokenReadinessText(v){
  const statuses={evidence_ready:'所选日账户证据已对账。此结果不是渠道归属确认；归属生效状态请重新读取上方配置。',token_not_observed:'所选日未观察到该令牌，不能据此确认归属。',waiting_second_scan:'等待第二轮独立扫描；原统计不受影响。',scan_not_completed:'令牌扫描尚未完成核验。',evidence_missing:'所选日尚无令牌证据。',evidence_invalid:'令牌证据未通过完整性校验。',pricing_evidence_changed:'计价明细发生变化，等待重新核验。',window_open:'请选择已经结束的自然日。',reconciliation_blocked:'部分小时缺少数据或对账未通过，暂不用于渠道拆分。',unconfigured:'尚未配置令牌 ID。',unsupported:'该上游暂不支持此项核验。',verification_unavailable:'本地核验条件尚未就绪。'};
  let text=statuses[v.status]||'未取得可确认的核验结果，不能据此判断归属及数据完整性。';
  if(Array.isArray(v.hours)&&v.hours.length===24){text+=` 已对账 ${Number(v.ready_hours)||0}/24 小时`;if(v.rounding_hours)text+=`，其中 ${Number(v.rounding_hours)} 小时存在允许范围内的舍入差额`;text+='。'}
  return text;
}
async function tokenEditorAction(panel,action){
  if(!panel||cm.financeMode!=='domain'||!cm.financeDomain||!cm.report?.finance?.can_edit)return;
  if(financeSubmissionPending()){showFinanceMessage('倍率配置请求正在处理，请等待结果后再操作令牌配置。',true);return}
  let state=tokenEditors.get(panel);
  if(!state){state={domain:cm.financeDomain.domain,channelID:Number(panel.dataset.cmTokenPanel),config:null,busy:false};tokenEditors.set(panel,state)}
  if(!tokenEditorCurrent(panel,state)||state.busy)return;
  if(action==='discard'){if(state.config)tokenEditorForm(panel,state);clearResolvedTokenFinanceNotice();return}
  if(action==='load'&&tokenEditorDirty(panel,state)&&!window.confirm('重新读取将放弃尚未保存的令牌 ID，是否继续？'))return;
  let body,url='/channels/upstream/token-config',method='GET';
  const query=new URLSearchParams({domain:state.domain,channel_id:String(state.channelID)});
  try{
    if(action==='save'){
      if(!state.config)return;
      const id=canonicalTokenInput(panel.querySelector('[data-cm-token-id]')?.value);
      if(id===state.config.upstream_token_id){panel.querySelector('[data-cm-token-id]').value=id;tokenEditorMessage(panel,'令牌 ID 没有变化，无需保存。');clearResolvedTokenFinanceNotice();return}
      if(!id&&!window.confirm('清空令牌 ID 将恢复未配置状态；本次不会改写历史消费。是否继续？'))return;
      body={domain:state.domain,channel_id:state.channelID,account_epoch:state.config.account_epoch,expected_revision:state.config.revision,upstream_token_id:id};method='POST';
    }else if(action==='check'){
      if(!state.config?.upstream_token_id){tokenEditorMessage(panel,'请先填写并单独保存令牌 ID。',true);return}
      if(tokenEditorDirty(panel,state)){tokenEditorMessage(panel,'请先保存或放弃输入，再核验已保存的令牌。',true);return}
      const date=panel.querySelector('[data-cm-token-day]')?.value||'';
      const day=Date.parse(date+'T00:00:00+08:00')/1000;
      if(!/^\d{4}-\d{2}-\d{2}$/.test(date)||!Number.isFinite(day)||cstDate(day)!==date)throw Error('请选择有效的核验日期。');
      query.set('day_ts',String(day));url='/channels/upstream/token-check';
    }else if(action!=='load')return;
  }catch(error){tokenEditorMessage(panel,error.message,true);return}
  if(!state.config)panel.innerHTML='<p data-cm-token-message role="status" aria-live="polite"></p><button type="button" data-cm-token-action="load">重新读取</button>';
  state.busy=true;
  panel.querySelectorAll('button,input').forEach(el=>el.disabled=true);
  tokenEditorMessage(panel,action==='save'?'正在保存令牌配置…':action==='check'?'正在核验本机已采集证据，不访问上游…':'正在读取令牌配置…');
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),10000);
  try{
    const res=await fetch(method==='GET'?url+'?'+query:url,{method,headers:{Accept:'application/json',...(body?{'Content-Type':'application/json'}:{})},...(body?{body:JSON.stringify(body)}:{}),signal:controller.signal});
    if(!tokenEditorCurrent(panel,state))return;
    if(res.status===401){location.href='/login';return}
    const data=await res.json();if(!tokenEditorCurrent(panel,state))return;
    if(!res.ok)throw Error(res.status===409?'配置已被其他操作修改，请重新读取后确认；没有自动覆盖。':data.error||`HTTP ${res.status}`);
    if(action==='check'){tokenEditorMessage(panel,tokenReadinessText(data),!['evidence_ready','token_not_observed','waiting_second_scan'].includes(data.status));return}
    if(data.domain!==state.domain||data.channel_id!==state.channelID||typeof data.upstream_token_id!=='string'||!Number.isSafeInteger(data.revision)||!/^[a-f0-9]{64}$/.test(data.account_epoch))throw Error('返回配置不完整，请重新读取，暂不保存。');
    state.config=data;tokenEditorForm(panel,state);
    if(action==='save')tokenEditorMessage(panel,'令牌配置已单独保存；倍率未修改，历史账单未重算。');
  }catch(error){
    if(tokenEditorCurrent(panel,state))tokenEditorMessage(panel,action==='save'?`未能确认保存结果：${error.name==='AbortError'?'请求超时':error.message}。请重新读取确认，系统不会自动重试保存。`:error.name==='AbortError'?'读取超时，请稍后重试。':error.message,true);
  }finally{
    clearTimeout(timer);state.busy=false;
    if(tokenEditorCurrent(panel,state)){panel.querySelectorAll('button,input').forEach(el=>el.disabled=false);clearResolvedTokenFinanceNotice()}
  }
}
function setFinanceMode(mode){
  cm.financeMode=mode;
  $('cmFinanceGlobalSection').hidden=mode!=='site';
  $('cmFinanceGlobalGroups').hidden=mode!=='site';
  $('cmFinanceDomainSection').hidden=mode!=='domain';
  $('cmFinanceDomainChannels').hidden=mode!=='domain';
}
function showFinanceDialog(){
  $('cmFinanceMask').hidden=false;$('cmFinanceDialog').classList.add('show');$('cmFinanceDialog').setAttribute('aria-hidden','false');
  document.body.classList.add('cm-dialog-open');
}
function openSiteFinance(){
  if(!cm.report?.finance?.can_edit)return;
  if(cm.financeMode&&!financeDialogCanLeave())return;
  tokenEditors.clear();
  cm.financeDomain=null;cm.financeChannel=null;cm.financeChannels=[];
  cm.financeGroups=Array.isArray(cm.report.website_groups)?cm.report.website_groups.slice():[];
  const global=cm.report.finance||{};
  $('cmFinanceScope').textContent='网站计价配置';
  $('cmFinanceTitle').textContent='网站计价基准';
  $('cmFinanceSubtitle').textContent='全站唯一配置；分组目录与当前倍率来自 NewAPI 分组管理，修改后会影响所有主域名和所有渠道的成本对照，并为受影响主域名保留版本。';
  $('cmFinanceFX').value=global.fx_benchmark||7;$('cmFinanceSitePaid').value=global.site_recharge_paid||1;$('cmFinanceSiteCredit').value=global.site_recharge_credit||1;
  $('cmFinanceFormulaTitle').textContent='网站计价折扣 = 我方分组倍率 × (我方充值支付 ÷ 我方充值到账) ÷ 折扣基准';
  $('cmFinanceFormulaNote').textContent='这里只维护网站全局口径；具体上游渠道的基础倍率和折扣系数在对应渠道行中配置。';
  const syncedAt=+cm.report.website_groups_synced_at||0;
  $('cmFinanceGroupSource').textContent=syncedAt?`分组来源：NewAPI 分组管理 · 最近同步 ${dateTime(syncedAt)}`:'尚未同步 NewAPI 分组';
  $('cmFinanceSyncGroups').hidden=false;
  $('cmFinanceSave').textContent='保存网站计价基准';setFinanceMode('site');showFinanceMessage('');renderFinanceRows();showFinanceDialog();
  setTimeout(()=>$('cmFinanceFX')?.focus(),30);
}
function openFinance(domainKey){
  if(!cm.report?.finance?.can_edit)return;
  const domain=(cm.report.domains||[]).find(item=>item.key===domainKey&&item.configured);
  if(!domain)return;
  if(cm.financeMode&&!financeDialogCanLeave())return;
  tokenEditors.clear();
  cm.financeDomain=domain;cm.financeChannel=null;cm.financeGroups=[];
  cm.financeChannels=(domain.vendors||[]).flatMap(vendor=>(vendor.channels||[]).filter(channel=>channel.current).map(channel=>({...channel,vendor:vendor.name})))
    .sort((a,b)=>channelStatusRank(a)-channelStatusRank(b)||(+a.id||0)-(+b.id||0));
  const upstream=domain.finance||{};
  $('cmFinanceScope').textContent='主域名倍率配置';
  $('cmFinanceTitle').textContent=`${domain.domain} · 倍率配置`;
  $('cmFinanceSubtitle').textContent=upstream.version
    ? `当前版本 v${upstream.version} · 生效于 ${dateTime(upstream.effective_at)}。更新会创建新版本，旧版本永久保留。`
    : '首次保存将创建倍率版本 v1，生效时间为保存时间。配置只保存在 Monitor 本地。';
  $('cmFinanceUpPaid').value=upstream.configured?upstream.recharge_paid:1;
  $('cmFinanceUpCredit').value=upstream.configured?upstream.recharge_credit:1;
  $('cmFinanceFormulaTitle').textContent='上游实际倍率 = 基础倍率 × 折扣系数 ÷ 上游充值比例';
  $('cmFinanceFormulaNote').textContent='上游充值比例 = 充值到账 ÷ 充值支付；下方集中维护该主域名的所有渠道和其服务分组倍率。';
  $('cmFinanceSave').textContent=upstream.version?'更新倍率配置':'保存倍率配置';setFinanceMode('domain');showFinanceMessage('');renderFinanceChannelRows();showFinanceDialog();
}
function closeFinance(){
  if(!cm.financeMode)return;
  if(!financeDialogCanLeave())return;
  tokenEditors.clear();
  cm.financeMode='';cm.financeDomain=null;cm.financeChannel=null;cm.financeGroups=[];
  $('cmFinanceMask').hidden=true;$('cmFinanceDialog').classList.remove('show');$('cmFinanceDialog').setAttribute('aria-hidden','true');
  document.body.classList.remove('cm-dialog-open');showFinanceMessage('');
}
async function syncWebsiteGroups(){
  if(cm.financeMode!=='site'||!cm.report?.finance?.can_edit)return;
  if(financeSubmissionPending())return;
  const button=$('cmFinanceSyncGroups');if(!button)return;
  button.disabled=true;showFinanceMessage('正在读取 NewAPI 分组管理…');
  try{
    let res=await fetch('/channels/finance/site-groups/sync',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:'{}'});
    if(res.status===401){location.href='/login';return}
    let data=await res.json();
    if(res.status===409&&data.confirmation_required){
      const count=Number(data.group_count)||0;
      const impact=Number(data.affected_domains)||0;
      const confirmed=window.confirm(`NewAPI 当前有 ${count} 个用户可用分组，网站计价目录将按此结果更新。${impact?`\n\n将为 ${impact} 个主域名追加倍率版本。`:''}\n现有历史版本会保留，是否继续？`);
      if(!confirmed){showFinanceMessage('已取消同步，当前网站分组和倍率未变更。');return}
      showFinanceMessage('正在确认并保存 NewAPI 分组…');
      res=await fetch('/channels/finance/site-groups/sync',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify({confirm_update:true,expected_global_revision:data.current_global_revision||''})});
      if(res.status===401){location.href='/login';return}
      data=await res.json();
    }
    if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);
    button.disabled=false;closeFinance();cm.loaded=false;await loadReport();
  }catch(error){showFinanceMessage(error.message||'同步失败，请稍后重试。',true)}finally{button.disabled=false}
}
async function saveFinance(){
  if(!cm.financeMode||!cm.report?.finance?.can_edit)return;
  if(financeSubmissionPending())return;
  if(tokenEditorHasPending(false))return;
  let endpoint,payload,kind;
  if(cm.financeMode==='site'){
    const values={fx_benchmark:financeNumber('cmFinanceFX'),site_recharge_paid:financeNumber('cmFinanceSitePaid'),site_recharge_credit:financeNumber('cmFinanceSiteCredit')};
    if(Object.values(values).some(value=>value==null)){showFinanceMessage('折扣基准和我方充值比例都必须填写大于 0 的数字。',true);return}
    const groups=[];for(let index=0;index<cm.financeGroups.length;index++){const site=financeGroupInput(index,'site');if(site!=null)groups.push({group:cm.financeGroups[index].name,site_multiplier:site,business_included:financeGroupBusinessIncluded(index)})}
    endpoint='/channels/finance/site';payload={...values,groups};kind='site';
  }else if(cm.financeMode==='domain'){
    const paid=financeNumber('cmFinanceUpPaid'),credit=financeNumber('cmFinanceUpCredit');
    if(paid==null||credit==null){showFinanceMessage('上游充值支付和到账都必须填写大于 0 的数字。',true);return}
    const rates=[];
    for(const input of document.querySelectorAll('[data-cm-domain-rate="multiplier"]')){
      const row=input.closest('.cm-finance-domain-channel');
      const groupNameInput=row.querySelector('[data-cm-domain-rate="group-name"]');
      const discountInput=row.querySelector('[data-cm-domain-rate="discount"]');
      const reapply=row.querySelector('[data-cm-rate-reapply]');
      // 批量接口会按最新分组重建提交的每一行，不能把只读回显当成用户修改。
      const changed=[groupNameInput,input,discountInput].some(field=>field.value!==field.defaultValue);
      if(!changed&&!reapply?.checked)continue;
      if(reapply&&!reapply.checked){showFinanceMessage(`#${input.dataset.channelId} 的服务分组已变更，请先确认将配置应用到当前分组。`,true);return}
      const multiplier=Number(input.value),discount=Number(discountInput?.value);
      const groupName=String(groupNameInput?.value||'').trim();
      const hasMultiplier=input.value.trim()!==''||!!discountInput?.value.trim()||!!groupName;
      if(!hasMultiplier){showFinanceMessage(`#${input.dataset.channelId} 不能通过清空输入框删除已保存的配置。`,true);return}
      if(!Number.isFinite(multiplier)||multiplier<=0||!Number.isFinite(discount)||discount<=0){showFinanceMessage(`#${input.dataset.channelId} 的上游基础倍率和折扣系数必须同时填写大于 0 的数字。`,true);return}
      rates.push({channel_id:+input.dataset.channelId,upstream_group_name:groupName,upstream_multiplier:multiplier,upstream_discount_factor:discount});
    }
    endpoint='/channels/finance/domain-rates';payload={domain:cm.financeDomain.domain,upstream_recharge_paid:paid,upstream_recharge_credit:credit,rates};kind='domain';
  }
  const button=$('cmFinanceSave');button.disabled=true;showFinanceMessage('正在核对配置版本…');
  try{
    let res=await fetch(endpoint,{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify(payload)});
    if(res.status===401){location.href='/login';return}
    let data=await res.json();
    if(res.status===409&&data.confirmation_required){
      if(kind==='domain'&&cm.financeDomain.finance?.version>0&&cm.financeDomain.finance.version!==data.current_version)throw new Error('倍率版本已变更，请刷新页面后重新核对。');
      const globalImpact=kind==='site'&&+data.affected_domains>0?`\n\n将为 ${data.affected_domains} 个主域名追加版本。`:'';
      const current=kind==='site'?'全站计价配置':`当前版本 v${data.current_version}`;
      const next=kind==='site'?'新版本':`v${data.next_version}`;
      const confirmed=window.confirm(`${current}需要确认更新。\n\n确认保存为 ${next} 吗？${globalImpact}\n旧版本会完整保留，新版本从确认保存时开始生效。`);
      if(!confirmed){showFinanceMessage('已取消更新，当前版本未变更。');return}
      showFinanceMessage('正在创建新配置版本…');
      const confirmPayload={...payload,confirm_update:true};if(kind==='site')confirmPayload.expected_global_revision=data.current_global_revision||'';else confirmPayload.expected_version=data.current_version;
      res=await fetch(endpoint,{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify(confirmPayload)});
      if(res.status===401){location.href='/login';return}
      data=await res.json();
    }
    if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);
    // “没有变化”只表示数据库中的值已经相同，当前弹窗仍可能来自保存前
    // 的旧报表。无论是否创建新版本，都重新读取 SQLite 作为页面真相源。
    button.disabled=false;closeFinance();cm.loaded=false;await loadReport();
  }catch(error){showFinanceMessage(error.message||'保存失败，请稍后重试。',true)}finally{button.disabled=false}
}

function showUpstreamMessage(message,error=false){
  const el=$('cmUpstreamMessage');if(!el)return;
  el.textContent=message||'';el.classList.toggle('error',!!error);
}
function resetUpstreamDiagnostic(clearRecovery=true){
  upstreamRecoverySeq++;
  upstreamRecoveryAbort?.abort();upstreamRecoveryAbort=null;
  stopUpstreamRecoveryStatus();
  upstreamRecoveryWatch=null;
  if(clearRecovery){upstreamRecoveryData=null;if($('cmUpstreamRecoveryRows'))$('cmUpstreamRecoveryRows').textContent='正在读取同步状态…'}
  else renderUpstreamRecoveryRows();
  if(clearRecovery&&$('cmUpstreamRecovery'))$('cmUpstreamRecovery').hidden=true;
  upstreamDiagnosticSeq++;
  upstreamDiagnosticAbort?.abort();upstreamDiagnosticAbort=null;
  const box=$('cmUpstreamDiagnostic');if(box){box.hidden=true;box.innerHTML=''}
  if($('cmUpstreamDetect'))$('cmUpstreamDetect').disabled=false;
}
function renderUpstreamDiagnostic(data){
  const box=$('cmUpstreamDiagnostic');if(!box)return;
  const labels={ok:'通过',warning:'需确认',error:'异常',skipped:'未检测'};
  const providers={newapi:'NewAPI',sub2api:'Sub2API',aicodewith:'AICodeWith（春秋）',tokenforce:'海南海纳（TokenForce MaaS）',openox:'OpenOx',orion:'Orion',volcengine:'火山引擎（方舟）',tencent:'腾讯云（TokenHub）',unknown:'尚未识别'};
  const confidence={configured:'按已保存类型测试',compatible:'兼容接口特征',suspected:'仅疑似，需确认',unknown:'信息不足'};
  box.hidden=false;
  box.innerHTML=`<h3>检测结果：${esc(providers[data.provider]||'尚未识别')}</h3><small>${esc(confidence[data.confidence]||'信息不足')}</small>
    ${(Array.isArray(data.checks)?data.checks:[]).map(item=>`<p><b>${esc(labels[item.status]||'未检测')} · ${esc(item.name)}</b><br>${esc(item.message)}${item.action?`<br><small>处理建议：${esc(item.action)}</small>`:''}</p>`).join('')}
    <h4>如何配置</h4><ol>${(Array.isArray(data.instructions)?data.instructions:[]).map(text=>`<li>${esc(text)}</li>`).join('')}</ol><small>${esc(data.scope||'')}</small>
    <p><small>检测使用已保存的账号；刚输入但未保存的凭据不会提交。请先保存并验证，再检测配置问题。</small></p>`;
}
async function diagnoseUpstream(){
  if(!cm.upstreamDomain||!cm.upstreamConfig)return;
  resetUpstreamDiagnostic(false);
  const seq=upstreamDiagnosticSeq,domain=cm.upstreamDomain.domain;
  const controller=new AbortController();upstreamDiagnosticAbort=controller;
  // Allow the server's 55s queue + probe budget to return actionable results.
  const timeout=setTimeout(()=>controller.abort(),60000);
  $('cmUpstreamDetect').disabled=true;
  const box=$('cmUpstreamDiagnostic');box.hidden=false;box.textContent='正在按上游限频检测类型与已保存配置，最长约一分钟，不修改账号或账单…';
  try{
    const response=await fetch('/channels/upstream/diagnose',{method:'POST',headers:{'Content-Type':'application/json',Accept:'application/json'},signal:controller.signal,
      body:JSON.stringify({domain,base_url:$('cmUpstreamBaseURL').value.trim()})});
    const data=await response.json();
    if(seq!==upstreamDiagnosticSeq||cm.upstreamDomain?.domain!==domain)return;
    if(!response.ok)throw Error(data.error||'检测失败，请稍后重试');
    renderUpstreamDiagnostic(data);
  }catch(error){
    if(seq!==upstreamDiagnosticSeq||cm.upstreamDomain?.domain!==domain)return;
    box.hidden=false;box.textContent=error.name==='AbortError'?'检测超时，未修改配置；请稍后重试。':error.message;
  }finally{
    clearTimeout(timeout);
    if(seq===upstreamDiagnosticSeq){$('cmUpstreamDetect').disabled=false;upstreamDiagnosticAbort=null}
  }
}
function refreshAICodeWithKeyRows(){
  const list=$('cmUpstreamAPIKeyList');if(!list)return;
  const rows=[...list.querySelectorAll('.cm-upstream-key-row')];
  if(!rows.length){addAICodeWithKeyInput();return}
  rows.forEach((row,index)=>{
    const number=row.querySelector('[data-api-key-number]');if(number)number.textContent=String(index+1);
    const remove=row.querySelector('[data-remove-api-key]');if(remove)remove.hidden=rows.length===1&&!row.dataset.slotId;
  });
}
function addSavedAICodeWithKeySlot(slot){
  const list=$('cmUpstreamAPIKeyList');if(!list||!slot?.slot_id)return;
  const row=document.createElement('div');row.className='cm-upstream-key-row saved';row.dataset.slotId=slot.slot_id;
  const number=document.createElement('span');number.dataset.apiKeyNumber='';
  const name=document.createElement('input');name.type='text';name.maxLength=64;name.autocomplete='off';name.className='cm-upstream-api-key-name';name.placeholder='名称，例如：主账号';name.value=slot.name||'';name.dataset.originalName=slot.name||'';name.setAttribute('aria-label',`${slot.label||'已保存 Key'} 的名称`);
  const label=document.createElement('span');label.className='cm-upstream-saved-key';label.textContent=`${slot.label||'已保存 Key'} · ${slot.status==='ok'?'同步正常':slot.status==='error'?'同步异常':'等待同步'}`;
  const remove=document.createElement('button');remove.type='button';remove.dataset.removeApiKey='';remove.textContent='删除';
  row.append(number,name,label,remove);list.append(row);refreshAICodeWithKeyRows();
}
function addAICodeWithKeyInput(value='',keyName=''){
  const list=$('cmUpstreamAPIKeyList');if(!list)return;
  const row=document.createElement('div');row.className='cm-upstream-key-row';
  const number=document.createElement('span');number.dataset.apiKeyNumber='';
  const name=document.createElement('input');name.type='text';name.maxLength=64;name.autocomplete='off';name.placeholder='名称，例如：Claude 主线路';name.className='cm-upstream-api-key-name';name.value=keyName;
  const input=document.createElement('input');input.type='password';input.autocomplete='new-password';input.placeholder='sk-acw-...';input.className='cm-upstream-api-key';input.value=value;
  const remove=document.createElement('button');remove.type='button';remove.dataset.removeApiKey='';remove.textContent='删除';
  row.append(number,name,input,remove);list.append(row);refreshAICodeWithKeyRows();
  if(value===''&&keyName==='')name.focus();
}
function resetAICodeWithKeyInputs(){
  const list=$('cmUpstreamAPIKeyList');if(!list)return;
  cm.removedAICodeWithKeyIDs.clear();list.replaceChildren();addAICodeWithKeyInput('');
}
function renderAICodeWithKeySlots(slots){
  const list=$('cmUpstreamAPIKeyList');if(!list)return;
  cm.removedAICodeWithKeyIDs.clear();list.replaceChildren();
  (slots||[]).forEach(addSavedAICodeWithKeySlot);addAICodeWithKeyInput('');
}
function readAICodeWithKeyChanges(){
  const additions=[],renames=[];
  document.querySelectorAll('.cm-upstream-key-row').forEach(row=>{
    const name=(row.querySelector('.cm-upstream-api-key-name')?.value||'').trim();
    if(row.dataset.slotId){
      const original=row.querySelector('.cm-upstream-api-key-name')?.dataset.originalName||'';
      if(name!==original)renames.push({slot_id:row.dataset.slotId,name});
      return;
    }
    const apiKey=(row.querySelector('.cm-upstream-api-key')?.value||'').trim();
    if(apiKey||name)additions.push({name,api_key:apiKey});
  });
  return {additions,renames};
}
function updateAICodeWithKeyHelp(account){
  const help=$('cmUpstreamAPIKeysHelp');if(!help)return;
  const count=Number(account?.api_key_count)||0;
  help.textContent=count>0
    ?`已加密保存 ${count} 把 Key。名称可随时修改且不访问上游；可单独追加或删除，无需重新输入已保存 Key，页面永不回显密钥。`
    :'为每把 Key 填写名称和密钥，可按实际数量继续添加。每把 Key 只读自身消费，Monitor 完整取数后原子求和。';
}
function syncUpstreamFields(){
  const provider=$('cmUpstreamProvider')?.value||'newapi';
  document.querySelectorAll('.cm-upstream-newapi').forEach(el=>el.hidden=provider!=='newapi');
  document.querySelectorAll('.cm-upstream-sub2api').forEach(el=>el.hidden=provider!=='sub2api');
  document.querySelectorAll('.cm-upstream-aicodewith').forEach(el=>el.hidden=provider!=='aicodewith');
  document.querySelectorAll('.cm-upstream-tokenforce').forEach(el=>el.hidden=provider!=='tokenforce');
  if(provider==='tokenforce'&&$('cmUpstreamUnitPerUSD'))$('cmUpstreamUnitPerUSD').value='1';
  document.querySelectorAll('.cm-upstream-openox').forEach(el=>el.hidden=provider!=='openox');
  document.querySelectorAll('.cm-upstream-orion').forEach(el=>el.hidden=provider!=='orion');
  document.querySelectorAll('.cm-upstream-volcengine').forEach(el=>el.hidden=provider!=='volcengine'&&provider!=='tencent');
  document.querySelectorAll('.cm-upstream-volcengine-only').forEach(el=>el.hidden=provider!=='volcengine');
  document.querySelectorAll('.cm-upstream-tencent-only').forEach(el=>el.hidden=provider!=='tencent');
  if($('cmUpstreamVolcAKLabel'))$('cmUpstreamVolcAKLabel').textContent=provider==='tencent'?'SecretId':'AccessKey ID';
  if($('cmUpstreamVolcSKLabel'))$('cmUpstreamVolcSKLabel').textContent=provider==='tencent'?'SecretKey':'Secret Access Key';
  const sub2AuthMode=$('cmUpstreamAuthMode')?.value||'password';
  document.querySelectorAll('.cm-upstream-sub2-password').forEach(el=>el.hidden=provider!=='sub2api'||sub2AuthMode!=='password');
  document.querySelectorAll('.cm-upstream-sub2-refresh').forEach(el=>el.hidden=provider!=='sub2api'||sub2AuthMode!=='refresh_token');
  const usageSupported=provider==='newapi'||provider==='sub2api'||provider==='aicodewith'||provider==='tokenforce'||provider==='openox'||provider==='orion'||provider==='volcengine'||provider==='tencent';
  const usageOption=document.querySelector('.cm-upstream-usage-option');
  if(usageOption)usageOption.hidden=!usageSupported;
  if($('cmUpstreamUsageLabel'))$('cmUpstreamUsageLabel').textContent=provider==='aicodewith'?'同步按 Key 消费账单':provider==='sub2api'?'同步消费汇总（Sub2API）':provider==='tokenforce'?'同步调用明细（TokenForce）':'同步消费日志（NewAPI）';
  if($('cmUpstreamUsageHelp'))$('cmUpstreamUsageHelp').textContent=provider==='aicodewith'
    ?'每 30 分钟同步当天累计；历史每批最多 31 个中国自然日，按天口径展示，不伪造小时明细'
    :provider==='tokenforce'
      ?'按 orgId 分页读取调用明细，严格校验 total、首页指纹、Request ID 和时间边界；最多回填最近 7 天，不保存远端原始日志'
    :provider==='sub2api'
      ?'优先使用小时汇总接口，旧版站点自动降级为单日汇总；当天追平与历史补数独立，不保存原始日志'
      :'默认每 30 分钟分页串行汇总；完整取得时间窗口后才原子替换本地汇总，不保存上游原始内容';
  if(provider==='aicodewith'&&!document.querySelector('.cm-upstream-api-key'))resetAICodeWithKeyInputs();
  if(provider==='openox'){
    if($('cmUpstreamUsageLabel'))$('cmUpstreamUsageLabel').textContent='同步 OpenOx 账面用量（含订阅抵扣）';
    if($('cmUpstreamUsageHelp'))$('cmUpstreamUsageHelp').textContent='按中国自然日分页读取，再汇总为小时；估算记录保留暂定标记，不重建费用。不代表钱包实际扣款或现金成本。';
  }
  if(provider==='orion'){
    if($('cmUpstreamUsageLabel'))$('cmUpstreamUsageLabel').textContent='同步请求明细（Orion）';
    if($('cmUpstreamUsageHelp'))$('cmUpstreamUsageHelp').textContent='按小时游标分页读取已应答请求的计费金额并汇总；完整取得窗口后才替换本地汇总，不保存上游原始内容';
  }
  if(provider==='volcengine'){
    if($('cmUpstreamUsageLabel'))$('cmUpstreamUsageLabel').textContent='同步按日账单（火山引擎）';
    if($('cmUpstreamUsageHelp'))$('cmUpstreamUsageHelp').textContent='读取费用中心账单明细的应付金额（人民币），按中国自然日汇总；最近三天反复复核，结算前标记待结算，不伪造小时明细';
  }
  if(provider==='tencent'){
    if($('cmUpstreamUsageLabel'))$('cmUpstreamUsageLabel').textContent='同步按小时账单（腾讯云 TokenHub）';
    if($('cmUpstreamUsageHelp'))$('cmUpstreamUsageHelp').textContent='每小时读取费用中心账单明细，只统计 TokenHub 的优惠后总价（人民币）；出账有延迟，最近约 8 小时不显示，24 小时内标记待结算';
  }
}
function upstreamState(status,enabled=true){
  if(!enabled)return {label:'已停用',level:'neutral'};
  if(status==='ok')return {label:'正常',level:'ok'};
  if(status==='error')return {label:'异常',level:'bad'};
  if(status==='reconnect'||status==='paused')return {label:'已暂停，待检测',level:'bad'};
  if(status==='unsupported')return {label:'待适配',level:'bad'};
  if(status==='stale')return {label:'数据陈旧',level:'warn'};
  if(status==='global_off')return {label:'灰度关闭',level:'neutral'};
  if(status==='disabled')return {label:'未开启',level:'neutral'};
  if(status==='queued')return {label:'等待首次同步',level:'warn'};
  if(status==='complete')return {label:'已完成',level:'ok'};
  if(status==='retry')return {label:'退避重试',level:'warn'};
  if(status==='blocked')return {label:'同步受阻',level:'bad'};
  if(status==='paging'||status==='backfilling')return {label:'历史补全',level:'warn'};
  return {label:'等待同步',level:'warn'};
}
function renderUpstreamStatus(account){
  renderUpstreamRecoveryOptions(account);
  const el=$('cmUpstreamStatus');if(!el)return;
  if(!account?.configured){el.hidden=true;el.innerHTML='';return}
  const balanceState=upstreamState(account.balance_effective_status||account.status,account.enabled);
  const balanceSnapshot=window.channelDataStatus.balanceSnapshot(account);
  const usageState=account.usage_sync_enabled?upstreamState(account.usage_tail_phase||account.usage_effective_status||account.usage_status,account.enabled):{label:'未开启',level:'neutral'};
  const historyState=account.usage_sync_enabled?upstreamState(account.usage_history_phase,account.enabled):{label:'未开启',level:'neutral'};
  const balance=!balanceSnapshot.known?'尚未取得余额':`${balanceSnapshot.verified?'当前余额':'最近余额快照'} ${usd(account.balance_usd)}`;
  const nativeBalance=account.native_currency==='CNY'&&account.balance_raw!=null&&account.unit_per_usd>0
    ?`<em>上游原始余额 ¥${Number(account.balance_raw).toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2})} · 按 ${Number(account.unit_per_usd).toLocaleString(undefined,{maximumFractionDigits:6})} CNY/USD 归一</em>`:'';
  const adapter=account.usage_adapter_name||'尚未确定同步适配器';
  const granularity=account.usage_granularity==='day'?'按天汇总':'按小时汇总';
  const backfill=account.usage_history_phase==='paused'?'历史补数已暂停，请检测并恢复':account.usage_history_phase==='complete'?'历史补数已完成':account.usage_history_phase==='queued'?'历史补数等待首次调度':account.usage_history_phase==='retry'?'历史补数退避重试':account.usage_history_phase==='blocked'?'历史补数受阻':account.usage_backfill_progress?'历史补数断点续传':'历史补数中';
  const balanceError=account.last_error?`<em class="cm-upstream-status-error">余额错误：${esc(account.last_error)}</em>`:'';
  const usageError=account.usage_last_error?`<em class="cm-upstream-status-error">当天追平：${esc(account.usage_last_error)}</em>`:'';
  const historyError=account.usage_backfill_last_error?`<em class="cm-upstream-status-error">历史补数：${esc(account.usage_backfill_last_error)}</em>`:'';
  const historyProgress=account.usage_backfill_progress?`<span>历史补数：${esc(account.usage_backfill_progress)}</span>`:'';
  el.className=`cm-upstream-status cm-upstream-status-v2 ${esc(account.status||'pending')}`;
  el.innerHTML=`<div class="cm-upstream-status-head"><div><small>${esc(account.provider_name||account.provider||'上游账户')}</small><b>${esc(account.account_masked||'已配置账户')}</b></div><span>${account.enabled?'后台自动同步已开启':'后台自动同步已停用'}</span></div>
    <div class="cm-upstream-status-grid">
      <section class="cm-upstream-status-lane"><header><b>余额快照</b><span class="cm-upstream-status-chip ${balanceState.level}">${balanceState.label}</span></header><strong>${esc(balance)}</strong><span>最近成功 ${esc(dateTime(account.last_success_at))}<br>下次计划 ${esc(dateTime(account.next_sync_at))}</span>${nativeBalance}${account.unit_assumed?'<em>NewAPI 未公开换算单位，暂按默认 500,000 quota / USD 展示</em>':''}${balanceError}</section>
      <section class="cm-upstream-status-lane"><header><b>上游消费账单</b><span class="cm-upstream-status-chip ${usageState.level}">${usageState.label}</span></header>${account.usage_sync_enabled&&!account.usage_worker_enabled?'<strong>全局灰度闸门已关闭</strong><span>配置已保留，当前不会访问上游；余额同步不受影响。</span>':account.usage_sync_enabled?`<strong>${esc(adapter)} · ${esc(granularity)}</strong><span>当天水位 ${esc(dateTime(account.usage_data_until))}<br>最近成功 ${esc(dateTime(account.usage_last_success_at))} · 下次 ${esc(dateTime(account.usage_next_sync_at))}</span><div class="cm-upstream-status-progress"><span><small>当天追平</small><b>${esc(usageState.label)}</b></span><span><small>历史任务</small><b class="${esc(historyState.level)}">${esc(backfill)}</b></span></div>${usageError}${account.usage_review_progress?`<span>${account.provider==='tencent'?'账单采集':'已入账时段复核'}：${esc(account.usage_review_progress)}</span>`:''}${historyError}${historyProgress}`:'<strong>消费同步未开启</strong><span>开启后才会低频读取该上游；页面查询始终只读 Monitor 本地 SQLite。</span>'}</section>
    </div>`;
  el.hidden=false;
}
function upstreamFundKind(kind){return ({topup:'主动充值',redemption:'兑换码',manual_topup:'手动充值',admin_add:'管理员增加',admin_subtract:'管理员扣减',admin_override:'管理员覆盖',signup_grant:'注册赠送',checkin_grant:'签到奖励',affiliate_grant:'推广赠送',system_adjustment:'系统调整',usage_refund:'消费退款',unknown:'待确认'})[kind]||kind||'待确认'}
function upstreamFundMoney(amount,currency){
  const prefix=currency==='CNY'?'¥':currency==='USD'?'$':'';
  return `${prefix}${Number(amount).toLocaleString(undefined,{maximumFractionDigits:6})}${currency?` ${currency}`:' 单位未注明'}`;
}
function renderUpstreamFunds(data){
  const el=$('cmUpstreamFunds');if(!el)return;
  if(!data){el.hidden=true;el.innerHTML='';return}
  const state=upstreamState(data.state?.status,data.capability!=='account_off');
  const supported=data.capability==='supported',summary=data.summary||{},events=data.events||[];
  const queryComplete=data.query_complete===true;
  const amountsComplete=queryComplete&&data.amounts_complete===true;
  const usdComplete=amountsComplete&&data.usd_totals_complete===true;
  const moneyPending=Number(summary.unknown_amount_events)>0||Number(summary.quarantined_events)>0;
  const syncLabel=state.label==='正常'?'采集正常':state.label;
  const statusLabel=!supported?'未采集':moneyPending?`${syncLabel} · 金额待核验`:syncLabel;
  const statusLevel=!supported?'neutral':state.level==='bad'?'bad':moneyPending?'warn':state.level;
  const paid=(data.paid_totals||[]).map(item=>`${item.currency==='CNY'?'¥':item.currency==='USD'?'$':''}${Number(item.amount).toLocaleString(undefined,{maximumFractionDigits:4})} ${item.currency}`).join(' · ');
  const paidSummary=[paid,summary.paid_unknown_currency_events?`${nfmt(summary.paid_unknown_currency_events)} 笔币种未注明`:``].filter(Boolean).join(' · ')||'—';
  const upstreamTotals=(data.upstream_totals||[]).map(item=>{
    const parts=[];
    if(Number(item.credited))parts.push(`入账 ${upstreamFundMoney(item.credited,item.currency)}`);
    if(Number(item.debited))parts.push(`扣减 ${upstreamFundMoney(item.debited,item.currency)}`);
    if(Number(item.refunded))parts.push(`退款 ${upstreamFundMoney(item.refunded,item.currency)}`);
    return parts.join(' / ');
  }).filter(Boolean).join(' · ');
  const rows=events.slice(0,30).map(event=>{
    let amount='金额未解析';
    if(event.reparse_error)amount='已隔离（不计入汇总）';
    else if(event.kind==='admin_override'&&event.before_known&&event.after_known)amount=`${usd(event.before_usd)} → ${usd(event.after_usd)}`;
    else if(event.kind==='admin_override'&&event.upstream_before_known&&event.upstream_after_known)amount=`${upstreamFundMoney(event.upstream_before,event.upstream_currency)} → ${upstreamFundMoney(event.upstream_after,event.upstream_currency)}`;
    else if(event.after_known)amount=`设置为 ${usd(event.after_usd)}`;
    else if(event.upstream_after_known)amount=`设置为 ${upstreamFundMoney(event.upstream_after,event.upstream_currency)}`;
    else if(event.amount_known&&event.direction!=='info')amount=`${event.direction==='debit'?'-':'+'}${usd(event.amount_usd)}`;
    else if(event.upstream_amount_known&&event.direction!=='info')amount=`${event.direction==='debit'?'-':'+'}${upstreamFundMoney(event.upstream_amount,event.upstream_currency)}`;
    const paid=event.paid_known?`实付 ${event.paid_currency==='CNY'?'¥':event.paid_currency==='USD'?'$':''}${Number(event.paid_amount).toLocaleString(undefined,{maximumFractionDigits:4})}${event.paid_currency?' '+event.paid_currency:' 原币未知'}`:'—';
    return `<div class="cm-upstream-funds-row"><time>${esc(shortDateTime(event.occurred_at))}</time><span>${esc(upstreamFundKind(event.kind))}${event.observed_count>1?` ×${nfmt(event.observed_count)}`:''}</span><strong class="${event.direction==='debit'?'debit':event.direction==='credit'?'credit':'neutral'}">${esc(amount)}</strong><span><em>${esc(paid)}</em><small title="${esc(event.content||'')}">${esc((event.content||'').slice(0,72)||'无原文')}</small></span></div>`;
  }).join('');
  const reason=data.capability_reason||data.state?.last_error||'';
  const discovered=`已确认 USD 小计：入账 ${usd(summary.credited_usd)}、扣减 ${usd(summary.debited_usd)}、退款 ${usd(summary.refunded_usd)}`;
  const moneyReason=moneyPending?'仍有金额未知或已隔离记录，不能作为区间完整合计。'
    :upstreamTotals||Number(summary.usd_unknown_amount_events)>0?'原币金额分列保留；没有明确美元换算证据的记录，不并入 USD 合计。'
    :'仅包含已确认记录，区间覆盖或金额完整性尚未确认。';
  const moneyWarning=supported&&!usdComplete
    ?`<div class="cm-upstream-funds-warning">${esc(discovered)}。${esc(moneyReason)}</div>`:'';
  const coverageWarning=data.state?.history_scope==='provider_recent'
    ?'<div class="cm-upstream-funds-warning">该上游只提供近期活动快照；已采集记录会保留，但不能据此确认更早历史完整。</div>'
    :(!queryComplete&&supported?'<div class="cm-upstream-funds-warning">查询区间尚未完整覆盖，暂不发布合计；已确认小计不代表完整账户流水。</div>':'');
  const hiddenCount=Math.max(0,events.length-30),returned=Number(data.returned_events||events.length);
  el.innerHTML=`<header><div><b>最近 30 天上游资金流水</b><small>账户级证据，关联该主域名下的渠道；不会重复分摊到每个渠道。</small></div><span class="cm-upstream-status-chip ${statusLevel}">${esc(statusLabel)}</span></header>
    <div class="cm-upstream-funds-summary"><span>明确入账（USD）<b>${usdComplete?usd(summary.credited_usd):'—'}</b></span><span>管理扣减（USD）<b>${usdComplete?usd(summary.debited_usd):'—'}</b></span><span>消费退款（USD）<b>${usdComplete?usd(summary.refunded_usd):'—'}</b></span>${upstreamTotals?`<span>已确认上游账面原币小计<b>${esc(upstreamTotals)}</b></span>`:''}<span>明确实付小计（按原币）<b>${esc(paidSummary)}</b></span><span>金额或单位仍无法确认<b>${nfmt(summary.unknown_amount_events)} 条</b></span>${summary.quarantined_events?`<span>解析隔离<b>${nfmt(summary.quarantined_events)} 条</b></span>`:''}</div>
    <div class="cm-upstream-funds-list">${rows||`<div class="cm-upstream-funds-empty">${esc(reason||'当前查询区间没有发现资金事件。“没有记录”只在历史补全后才能理解为确认为空。')}</div>`}</div>
    ${(hiddenCount?`<div class="cm-upstream-funds-warning">当前展示最新 30 / 已返回 ${nfmt(returned)} 条；小计基于整个查询区间内已采集记录，完整性以提示为准。</div>`:'')}${(data.limited?'<div class="cm-upstream-funds-warning">服务端明细最多读取最新 500 条；上方汇总不受该上限影响。</div>':'')}${coverageWarning}${moneyWarning}${(data.limitations||[]).map(text=>`<div class="cm-upstream-funds-warning">${esc(text)}</div>`).join('')}`;
  el.hidden=false;
}
async function loadUpstreamFunds(domain){
  try{
    const res=await fetch('/channels/upstream/funds?domain='+encodeURIComponent(domain),{cache:'no-store',headers:{Accept:'application/json'}});if(res.status===401){location.href='/login';return}
    const data=await res.json();if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);if(cm.upstreamDomain?.domain!==domain)return;
    cm.upstreamFunds=data;renderUpstreamFunds(data);$('cmUpstreamFundsSync').hidden=data.capability!=='supported';
  }catch(error){if(cm.upstreamDomain?.domain!==domain)return;renderUpstreamFunds({capability:'error',capability_reason:error.message,summary:{},events:[]});$('cmUpstreamFundsSync').hidden=true}
}
async function openUpstream(domainKey){
  if(!cm.report?.finance?.can_edit)return;
  const domain=(cm.report.domains||[]).find(item=>item.key===domainKey&&item.configured);
  if(!domain)return;
  cm.upstreamDomain=domain;cm.upstreamConfig=null;cm.upstreamFunds=null;
  $('cmUpstreamOpenOxToken').value='';$('cmUpstreamOrionKey').value='';$('cmUpstreamVolcAK').value='';$('cmUpstreamVolcSK').value='';
  resetUpstreamDiagnostic();$('cmUpstreamDetect').disabled=true;
  $('cmUpstreamTitle').textContent=`${domain.domain} · 余额自动同步`;
  $('cmUpstreamSubtitle').textContent='正在读取当前配置…';
  $('cmUpstreamStatus').hidden=true;$('cmUpstreamFunds').hidden=true;
  $('cmUpstreamProvider').value='newapi';$('cmUpstreamBaseURL').value=`https://${domain.domain}`;if($('cmUpstreamCrossDomain'))$('cmUpstreamCrossDomain').checked=false;
  $('cmUpstreamUserID').value='';$('cmUpstreamAccessToken').value='';$('cmUpstreamSessionID').value='';if($('cmUpstreamClearSession'))$('cmUpstreamClearSession').checked=false;$('cmUpstreamEmail').value='';$('cmUpstreamAuthMode').value='password';$('cmUpstreamPassword').value='';$('cmUpstreamRefreshToken').value='';$('cmUpstreamOrgID').value='';$('cmUpstreamUnitPerUSD').value='';$('cmUpstreamTokenForceRefreshToken').value='';$('cmUpstreamTokenForceAPIKey').value='';resetAICodeWithKeyInputs();updateAICodeWithKeyHelp(null);$('cmUpstreamEnabled').checked=true;$('cmUpstreamUsageEnabled').checked=false;
  $('cmUpstreamSync').hidden=true;$('cmUpstreamUsageSync').hidden=true;$('cmUpstreamFundsSync').hidden=true;showUpstreamMessage('');syncUpstreamFields();
  $('cmUpstreamMask').hidden=false;$('cmUpstreamDialog').classList.add('show');$('cmUpstreamDialog').setAttribute('aria-hidden','false');
  document.body.classList.add('cm-dialog-open');
  try{
    const res=await fetch('/channels/upstream?domain='+encodeURIComponent(domain.domain),{cache:'no-store',headers:{Accept:'application/json'}});
    if(res.status===401){location.href='/login';return}
    const data=await res.json();if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);
    if(cm.upstreamDomain!==domain)return;
    cm.upstreamConfig=data;
    $('cmUpstreamDetect').disabled=false;
    $('cmUpstreamProvider').value=data.provider||'newapi';$('cmUpstreamBaseURL').value=data.base_url||`https://${domain.domain}`;if($('cmUpstreamCrossDomain'))$('cmUpstreamCrossDomain').checked=data.cross_domain_base_url===true;
    $('cmUpstreamUserID').value=data.user_id||'';$('cmUpstreamOrgID').value=data.provider==='tokenforce'?(data.user_id||''):'';$('cmUpstreamUnitPerUSD').value=data.provider==='tokenforce'?(data.unit_per_usd||''):'';$('cmUpstreamEmail').value=data.email||'';$('cmUpstreamEnabled').checked=data.enabled!==false;$('cmUpstreamUsageEnabled').checked=!!data.usage_sync_enabled;
    $('cmUpstreamSubtitle').textContent=data.account?.configured
      ?'令牌已加密保存；敏感字段留空表示保持原连接不变。'
      :'选择中转站类型并填写首次连接参数。';
    $('cmUpstreamSync').hidden=!data.account?.configured||data.enabled===false;
    $('cmUpstreamUsageSync').hidden=!data.account?.configured||data.enabled===false||!data.account?.usage_sync_enabled;
    if(data.provider==='aicodewith')renderAICodeWithKeySlots(data.account?.api_key_slots||[]);
    renderUpstreamStatus(data.account);updateAICodeWithKeyHelp(data.account);syncUpstreamFields();showUpstreamMessage('');renderDomainAlias(domain,data.account?.configured===true);if(data.account?.configured)await loadUpstreamFunds(domain.domain);else renderUpstreamFunds(null);
    setTimeout(()=>$('cmUpstreamBaseURL')?.focus(),20);
  }catch(error){showUpstreamMessage(error.message||'读取配置失败。',true)}
}
// Domain alias: another channel address of an already configured supplier
// (for example its origin IP) is attributed to that supplier's domain.
function domainAliasTargets(domain){
  // Prefer the server's list of configured upstream accounts: an alias target
  // usually has no channel of its own and so is absent from the domain list.
  if(Array.isArray(cm.report?.alias_targets))return cm.report.alias_targets.filter(target=>target!==domain.domain);
  const aliased=new Set((cm.report?.domains||[]).flatMap(d=>d.aliases||[]));
  return (cm.report?.domains||[]).filter(d=>d.domain!==domain.domain&&d.upstream?.configured&&!aliased.has(d.domain)).map(d=>d.domain).sort();
}
function renderDomainAlias(domain,accountConfigured){
  const box=$('cmDomainAlias');if(!box)return;
  const aliases=domain?.aliases||[];let html='';
  if(aliases.length){
    html=`<b>已归并到本域名的渠道地址</b><p>这些地址的渠道按本域名的上游账户核对成本；经营核算只从归并生效时起按本域名归属。</p><ul class="cm-alias-list">${aliases.map(alias=>`<li><code>${esc(alias)}</code><button type="button" class="cm-upstream-cancel" data-cm-alias-remove="${esc(alias)}">取消归并</button></li>`).join('')}</ul>`;
  }else if(domain&&!accountConfigured){
    const targets=domainAliasTargets(domain);
    if(targets.length)html=`<b>这是已配置上游的另一个地址？</b><p>如果 <code>${esc(domain.domain)}</code>（例如供应商的源站 IP）属于某个已配置上游，可以归并过去，渠道用量将与该上游账单对应。只影响 Monitor 统计，不改 NewAPI 路由；历史金额不迁移。</p><div class="cm-alias-row"><select id="cmDomainAliasTarget" aria-label="选择要归并到的上游"><option value="" selected>选择要归并到的上游…</option>${targets.map(target=>`<option value="${esc(target)}">${esc(target)}</option>`).join('')}</select><button type="button" class="cm-upstream-save" data-cm-alias-save="1" disabled>归并到所选上游</button></div>`;
  }
  box.innerHTML=html;box.hidden=!html;
}
async function saveDomainAlias(alias,target,button){
  if(button)button.disabled=true;
  try{
    const res=await fetch('/channels/domain-alias',{method:'POST',cache:'no-store',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify({alias,domain:target})});
    if(res.status===401){location.href='/login';return}
    const data=await res.json();if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);
    showUpstreamMessage(target?`已归并到 ${target}：${data.note||''}`:`已取消 ${alias} 的归并，下一轮渠道目录同步生效`);
    cm.loaded=false;await loadReport();
  }catch(error){showUpstreamMessage(error.message||'保存域名归并失败',true)}finally{if(button)button.disabled=button.matches('[data-cm-alias-save]')&&!$('cmDomainAliasTarget')?.value}
}
function closeUpstream(){
  $('cmUpstreamOpenOxToken').value='';$('cmUpstreamOrionKey').value='';$('cmUpstreamVolcAK').value='';$('cmUpstreamVolcSK').value='';
  resetUpstreamDiagnostic();renderDomainAlias(null,false);
  if(!cm.upstreamDomain)return;
  cm.upstreamDomain=null;cm.upstreamConfig=null;cm.upstreamFunds=null;renderUpstreamFunds(null);
  $('cmUpstreamAccessToken').value='';$('cmUpstreamSessionID').value='';if($('cmUpstreamClearSession'))$('cmUpstreamClearSession').checked=false;$('cmUpstreamPassword').value='';$('cmUpstreamRefreshToken').value='';$('cmUpstreamTokenForceRefreshToken').value='';$('cmUpstreamTokenForceAPIKey').value='';resetAICodeWithKeyInputs();updateAICodeWithKeyHelp(null);
  $('cmUpstreamMask').hidden=true;$('cmUpstreamDialog').classList.remove('show');$('cmUpstreamDialog').setAttribute('aria-hidden','true');
  document.body.classList.remove('cm-dialog-open');showUpstreamMessage('');
}
async function saveUpstream(){
  resetUpstreamDiagnostic();
  if(!cm.upstreamDomain||!cm.report?.finance?.can_edit)return;
  const provider=$('cmUpstreamProvider').value,baseURL=$('cmUpstreamBaseURL').value.trim();
  if(!baseURL){showUpstreamMessage('请填写站点地址。',true);return}
  const usageSupported=provider==='newapi'||provider==='sub2api'||provider==='aicodewith'||provider==='tokenforce'||provider==='openox'||provider==='orion'||provider==='volcengine'||provider==='tencent';
  const payload={domain:cm.upstreamDomain.domain,provider,base_url:baseURL,cross_domain_base_url:!!$('cmUpstreamCrossDomain')?.checked,enabled:$('cmUpstreamEnabled').checked,usage_sync_enabled:usageSupported&&$('cmUpstreamUsageEnabled').checked};
  if(provider==='newapi'){
    payload.user_id=Number($('cmUpstreamUserID').value);payload.access_token=$('cmUpstreamAccessToken').value.trim();payload.session_id=$('cmUpstreamSessionID').value.trim();payload.clear_session_id=!!$('cmUpstreamClearSession')?.checked;
    if(!Number.isInteger(payload.user_id)||payload.user_id<=0){showUpstreamMessage('请填写有效的 NewAPI 用户 ID。',true);return}
  }else if(provider==='openox'){
    payload.access_token=$('cmUpstreamOpenOxToken').value.trim();
    if(!payload.access_token&&cm.upstreamConfig?.provider!=='openox'){showUpstreamMessage('首次连接请填写 OpenOx 后台 auth_token。',true);return}
  }else if(provider==='orion'){
    payload.access_token=$('cmUpstreamOrionKey').value.trim();
    if(!payload.access_token&&cm.upstreamConfig?.provider!=='orion'){showUpstreamMessage('首次连接请填写 Orion 管理密钥（smk_ 开头）。',true);return}
  }else if(provider==='tencent'){
    payload.access_key_id=$('cmUpstreamVolcAK').value.trim();payload.secret_access_key=$('cmUpstreamVolcSK').value.trim();
    if(!!payload.access_key_id!==!!payload.secret_access_key){showUpstreamMessage('SecretId 和 SecretKey 需要一起填写。',true);return}
    if(!payload.access_key_id&&cm.upstreamConfig?.provider!=='tencent'){showUpstreamMessage('首次连接请填写腾讯云账单只读子账号的 SecretId 和 SecretKey。',true);return}
  }else if(provider==='volcengine'){
    payload.access_key_id=$('cmUpstreamVolcAK').value.trim();payload.secret_access_key=$('cmUpstreamVolcSK').value.trim();
    if(!!payload.access_key_id!==!!payload.secret_access_key){showUpstreamMessage('AccessKey ID 和 Secret Access Key 需要一起填写。',true);return}
    if(!payload.access_key_id&&cm.upstreamConfig?.provider!=='volcengine'){showUpstreamMessage('首次连接请填写火山引擎费用中心只读子用户的 AccessKey ID 和 Secret Access Key。',true);return}
  }else if(provider==='sub2api'){
    const authMode=$('cmUpstreamAuthMode').value;payload.email=$('cmUpstreamEmail').value.trim();
    if(authMode==='refresh_token')payload.refresh_token=$('cmUpstreamRefreshToken').value.trim();else payload.password=$('cmUpstreamPassword').value;
    if(!payload.email){showUpstreamMessage('请填写 Sub2API 登录邮箱。',true);return}
    if(authMode==='refresh_token'&&!payload.refresh_token&&!cm.upstreamConfig?.account?.configured){showUpstreamMessage('首次连接时请填写上游浏览器会话中的 Refresh Token。',true);return}
  }else if(provider==='aicodewith'){
    const keyChanges=readAICodeWithKeyChanges();payload.add_api_key_slots=keyChanges.additions;payload.rename_api_key_slots=keyChanges.renames;payload.remove_api_key_ids=[...cm.removedAICodeWithKeyIDs];
    if(payload.add_api_key_slots.some(item=>!item.api_key)){showUpstreamMessage('填写 Key 名称后，还需要填写对应的 AICodeWith API Key。',true);return}
    if(payload.add_api_key_slots.some(item=>!item.api_key.startsWith('sk-acw-'))){showUpstreamMessage('AICodeWith API Key 格式应为 sk-acw-...，请每把 Key 单独填写一行。',true);return}
  }else{
    payload.user_id=Number($('cmUpstreamOrgID').value);payload.unit_per_usd=1;payload.refresh_token=$('cmUpstreamTokenForceRefreshToken').value.trim();payload.api_key=$('cmUpstreamTokenForceAPIKey').value.trim();
    if(!Number.isInteger(payload.user_id)||payload.user_id<=0){showUpstreamMessage('请填写有效的 TokenForce 组织 ID（orgId）。',true);return}
    if(payload.api_key&&payload.refresh_token){showUpstreamMessage('API Key 与 Refresh Token 只填写其中一项。',true);return}
    if(!payload.api_key&&!payload.refresh_token&&!cm.upstreamConfig?.account?.configured){showUpstreamMessage('首次连接时请填写组织管理员 API Key（推荐）或 Refresh Token。',true);return}
  }
  const button=$('cmUpstreamSave');button.disabled=true;$('cmUpstreamSync').disabled=true;$('cmUpstreamUsageSync').disabled=true;showUpstreamMessage(payload.enabled?'正在安全连接并读取余额…':'正在停用自动同步…');
  try{
    const res=await fetch('/channels/upstream',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify(payload)});
    $('cmUpstreamOpenOxToken').value='';$('cmUpstreamOrionKey').value='';$('cmUpstreamVolcAK').value='';$('cmUpstreamVolcSK').value='';payload.access_key_id='';payload.secret_access_key='';
    $('cmUpstreamAccessToken').value='';$('cmUpstreamSessionID').value='';if($('cmUpstreamClearSession'))$('cmUpstreamClearSession').checked=false;$('cmUpstreamPassword').value='';$('cmUpstreamRefreshToken').value='';$('cmUpstreamTokenForceRefreshToken').value='';$('cmUpstreamTokenForceAPIKey').value='';payload.access_token='';payload.session_id='';payload.password='';payload.refresh_token='';payload.api_key='';payload.add_api_key_slots=[];payload.rename_api_key_slots=[];payload.remove_api_key_ids=[];
    if(res.status===401){location.href='/login';return}
    const data=await res.json();if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);
    cm.upstreamConfig={...(cm.upstreamConfig||{}),provider,base_url:baseURL,enabled:payload.enabled,account:data.account};
    if(provider==='aicodewith')renderAICodeWithKeySlots(data.account?.api_key_slots||[]);
    renderUpstreamStatus(data.account);updateAICodeWithKeyHelp(data.account);$('cmUpstreamSync').hidden=!data.account?.configured||!data.account?.enabled;$('cmUpstreamUsageSync').hidden=!data.account?.configured||!data.account?.enabled||!data.account?.usage_sync_enabled;
    cm.loaded=false;await loadReport();
    if(data.sync_error){showUpstreamMessage(`配置已保存，但本次同步失败：${data.sync_error}`,true);return}
    closeUpstream();
  }catch(error){$('cmUpstreamAccessToken').value='';$('cmUpstreamSessionID').value='';if($('cmUpstreamClearSession'))$('cmUpstreamClearSession').checked=false;$('cmUpstreamPassword').value='';$('cmUpstreamRefreshToken').value='';$('cmUpstreamTokenForceRefreshToken').value='';$('cmUpstreamTokenForceAPIKey').value='';if(provider==='aicodewith')renderAICodeWithKeySlots(cm.upstreamConfig?.account?.api_key_slots||[]);showUpstreamMessage(error.message||'保存失败，请稍后重试。',true)}finally{$('cmUpstreamOpenOxToken').value='';$('cmUpstreamOrionKey').value='';$('cmUpstreamVolcAK').value='';$('cmUpstreamVolcSK').value='';payload.access_token='';payload.access_key_id='';payload.secret_access_key='';button.disabled=false;$('cmUpstreamSync').disabled=false;$('cmUpstreamUsageSync').disabled=false}
}
async function syncUpstreamNow(){
  if(!cm.upstreamDomain)return;
  const button=$('cmUpstreamSync');button.disabled=true;$('cmUpstreamSave').disabled=true;$('cmUpstreamUsageSync').disabled=true;showUpstreamMessage('正在读取最新余额…');
  try{
    const res=await fetch('/channels/upstream/sync',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify({domain:cm.upstreamDomain.domain})});
    if(res.status===401){location.href='/login';return}
    const data=await res.json();if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);
    renderUpstreamStatus(data.account);cm.loaded=false;await loadReport();
    showUpstreamMessage(data.sync_error?`同步失败：${data.sync_error}`:'余额已更新。',!!data.sync_error);
  }catch(error){showUpstreamMessage(error.message||'同步失败，请稍后重试。',true)}finally{button.disabled=false;$('cmUpstreamSave').disabled=false;$('cmUpstreamUsageSync').disabled=false}
}

function upstreamUsageSyncFeedback(data){
  const account=data?.account;
  const until=Number(account?.usage_data_until);
  const coverage=Number.isFinite(until)&&until>0?`已采集账单截至 ${shortDateTime(until)}。`:'尚无可确认的账单水位。';
  if(data?.sync_skipped){
    const retry=Number(data.retry_at);
    const retryText=Number.isFinite(retry)&&retry>0&&Number.isFinite(new Date(retry*1000).getTime())?`下次计划 ${shortDateTime(retry)}。`:'';
    return {message:`${data.sync_error||'本次未执行消费同步。'}${retryText}${coverage}`,warning:data.sync_warning!==false};
  }
  if(data?.sync_error)return {message:`消费同步未完成：${data.sync_error}。${coverage}`,warning:true};
  // Also fail closed against an older server returning HTTP 200 for an isolated
  // no-op, or a provider yielding midway through its current-day collection.
  if(!account)return {message:'未取得消费同步结果，请刷新后查看数据同步状态。',warning:true};
  const state=account.usage_status;
  if(state==='reconnect')return {message:`消费同步已暂停：日志认证或权限异常，请先检测日志权限，必要时更新凭据。${coverage}`,warning:true};
  if(state==='error')return {message:`消费同步未完成：${account.usage_last_error||'请查看数据同步状态'}。${coverage}`,warning:true};
  if(state!=='ok'||!Number.isFinite(until)||until<=0)return {message:`消费同步尚未完成，请查看数据同步状态。${coverage}`,warning:true};
  // A successful history batch need not refresh today's watermark. State the
  // actual published boundary instead of claiming that today's data advanced.
  const history=account.usage_backfill_last_error?'历史补数仍有异常，请查看数据同步状态。'
    :account.usage_backfill_done?'':'历史补数尚未完成。';
  return {message:`消费同步检查完成。${coverage}${history}`,warning:!!account.usage_backfill_last_error};
}

async function syncUpstreamUsageNow(){
  if(!cm.upstreamDomain)return;
  const button=$('cmUpstreamUsageSync');button.disabled=true;$('cmUpstreamSave').disabled=true;$('cmUpstreamSync').disabled=true;showUpstreamMessage('正在检查消费同步任务；暂停或重试等待中的任务不会绕过保护…');
  try{
    const res=await fetch('/channels/upstream/usage-sync',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify({domain:cm.upstreamDomain.domain})});
    if(res.status===401){location.href='/login';return}
    const data=await res.json();if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);
    renderUpstreamStatus(data.account);cm.loaded=false;await loadReport();
    const feedback=upstreamUsageSyncFeedback(data);showUpstreamMessage(feedback.message,feedback.warning);
  }catch(error){showUpstreamMessage(error.message||'消费同步失败，请稍后重试。',true)}finally{button.disabled=false;$('cmUpstreamSave').disabled=false;$('cmUpstreamSync').disabled=false}
}

async function syncUpstreamFundsNow(){
  if(!cm.upstreamDomain)return;const domain=cm.upstreamDomain.domain,button=$('cmUpstreamFundsSync');button.disabled=true;$('cmUpstreamSave').disabled=true;$('cmUpstreamSync').disabled=true;$('cmUpstreamUsageSync').disabled=true;showUpstreamMessage('正在同步资金流水并校验分页…');
  try{const res=await fetch('/channels/upstream/funds-sync',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},body:JSON.stringify({domain})});if(res.status===401){location.href='/login';return}const data=await res.json();if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);await loadUpstreamFunds(domain);showUpstreamMessage('资金流水已更新，历史范围会按保护频率继续补全。')}
  catch(error){showUpstreamMessage(error.message||'资金流水同步失败。',true);await loadUpstreamFunds(domain)}finally{button.disabled=false;$('cmUpstreamSave').disabled=false;$('cmUpstreamSync').disabled=false;$('cmUpstreamUsageSync').disabled=false}
}

function renderUpstreamRecoveryOptions(account){
  const box=$('cmUpstreamRecovery');if(!box)return;
  box.hidden=!account?.configured;
  if(!box.hidden)loadUpstreamRecoveryStatus();
  else{stopUpstreamRecoveryStatus();upstreamRecoveryData=null;upstreamRecoveryWatch=null}
}

function stopUpstreamRecoveryStatus(){
  upstreamRecoveryStatusSeq++;
  upstreamRecoveryStatusAbort?.abort();upstreamRecoveryStatusAbort=null;
  clearTimeout(upstreamRecoveryTimer);upstreamRecoveryTimer=null;
}

function renderUpstreamRecoveryRows(){
  const box=$('cmUpstreamRecoveryRows');if(!box)return;
  if(!upstreamRecoveryData)return;
  const states={disabled:'不可执行',pending:'等待同步',synced:'最近已同步',complete:'任务已完成',blocked:'需先恢复消费',cooling:'等待重试',failed:'同步异常',collecting:'继续采集',verifying:'等待核验',mismatch:'对账待处理'};
  const tasks=upstreamRecoveryData?.tasks||[];
  box.innerHTML=tasks.map(item=>`<div class="cm-recovery-row"><div><b>${esc(item.label)}</b><span class="cm-recovery-state" data-state="${esc(item.state)}">${esc(states[item.state]||'状态未知')}</span><small>${esc(item.note||'')}${item.last_success_at>0?` · 最近成功读取 ${esc(dateTime(item.last_success_at))}`:''}${item.retry_at>0?` · 可再检测 ${esc(dateTime(item.retry_at))}`:''}</small></div>${item.can_recover===true||item.state==='cooling'?`<button type="button" data-recovery-task="${esc(item.task)}" ${item.can_recover!==true||upstreamRecoveryAbort?'disabled':''}>检查恢复</button>`:''}</div>`).join('');
}

async function loadUpstreamRecoveryStatus(){
  if(!cm.upstreamDomain)return;
  stopUpstreamRecoveryStatus();
  const domain=cm.upstreamDomain.domain,seq=upstreamRecoveryStatusSeq,controller=new AbortController();
  upstreamRecoveryStatusAbort=controller;
  const timeout=setTimeout(()=>controller.abort(),8000);
  const current=()=>seq===upstreamRecoveryStatusSeq&&cm.upstreamDomain?.domain===domain;
  $('cmUpstreamRecoveryRefresh').disabled=true;
  try{
    const response=await fetch(`/channels/upstream/recovery-status?domain=${encodeURIComponent(domain)}`,{headers:{Accept:'application/json'},cache:'no-store',signal:controller.signal});
    if(!current())return;
    if(response.status===401){location.href='/login';return}
    const data=await response.json();if(!current())return;
    if(!response.ok||data.domain!==domain||!Array.isArray(data.tasks))throw Error('status unavailable');
    upstreamRecoveryData=data;renderUpstreamRecoveryRows();
    const watch=upstreamRecoveryWatch;
    if(watch){
      const task=data.tasks.find(item=>item.task===watch.task);
      if(data.account_epoch!==watch.epoch){
        upstreamRecoveryWatch=null;showUpstreamMessage('账户配置已变化，已停止跟踪旧任务，请按当前状态检查。',true);
      }else if(['synced','complete'].includes(task?.state)&&Number(task.last_success_at)>watch.baseline&&Number(task.last_success_at)>=watch.queuedAt){
        upstreamRecoveryWatch=null;cm.loaded=false;
        showUpstreamMessage('已确认后台完成一批实际同步；历史覆盖是否齐全请查看数据同步状态。');
      }else if(['failed','blocked','cooling','disabled','mismatch'].includes(task?.state)){
        upstreamRecoveryWatch=null;showUpstreamMessage('后台尚未确认同步完成，请查看该任务当前状态；未清空历史数据。',true);
      }else if(--watch.remaining>0){
        upstreamRecoveryTimer=setTimeout(loadUpstreamRecoveryStatus,5000);
      }else{
        upstreamRecoveryWatch=null;showUpstreamMessage('尚未确认实际同步完成，已停止自动刷新；可稍后刷新状态，不必重复检测。');
      }
    }
  }catch(error){
    if(current()){
      upstreamRecoveryData=null;upstreamRecoveryWatch=null;
      $('cmUpstreamRecoveryRows').textContent='状态读取失败，请刷新重试；不会因此请求上游或清空数据。';
    }
  }finally{
    clearTimeout(timeout);
    if(current()){$('cmUpstreamRecoveryRefresh').disabled=false;upstreamRecoveryStatusAbort=null}
  }
}

async function recoverUpstreamTask(task){
  if(!cm.upstreamDomain||upstreamRecoveryAbort)return;
  const eligible=upstreamRecoveryData?.tasks?.find(item=>item.task===task&&item.can_recover===true);
  if(!eligible)return;
  const baseline=Number(eligible.last_success_at)||0,epoch=upstreamRecoveryData.account_epoch;
  stopUpstreamRecoveryStatus();upstreamRecoveryWatch=null;
  const domain=cm.upstreamDomain.domain,seq=++upstreamRecoverySeq;
  const controller=new AbortController();upstreamRecoveryAbort=controller;
  renderUpstreamRecoveryRows();
  const timeout=setTimeout(()=>controller.abort(),60000);
  showUpstreamMessage('正在检测所选接口；通过后恢复排期，不会清空历史数据…');
  try{
    const response=await fetch('/channels/upstream/recover',{method:'POST',headers:{Accept:'application/json','Content-Type':'application/json'},signal:controller.signal,body:JSON.stringify({domain,task})});
    if(seq!==upstreamRecoverySeq||cm.upstreamDomain?.domain!==domain)return;
    if(response.status===401){location.href='/login';return}
    const data=await response.json();
    if(seq!==upstreamRecoverySeq||cm.upstreamDomain?.domain!==domain)return;
    if(!response.ok)throw Error(data.error||`HTTP ${response.status}`);
    const known=['queued','waiting','blocked','not_needed'].includes(data.status);
    const retry=Number(data.retry_at),validRetry=retry>0&&Number.isFinite(new Date(retry*1000).getTime());
    showUpstreamMessage((known?data.message:'未取得有效恢复结果，请查看数据同步状态。')+(validRetry?` 下次可检测：${dateTime(retry)}`:''),!known||data.status==='blocked');
    if(data.status==='queued'){
      cm.loaded=false;
      // Poll only persisted local state, never repeat POST/probes or reset
      // unsaved fields. Old servers without a receipt cannot prove completion.
      if(Number(data.queued_at)>0)upstreamRecoveryWatch={task,epoch,baseline,queuedAt:Number(data.queued_at),remaining:12};
    }
    if(known)await loadUpstreamRecoveryStatus();
  }catch(error){
    if(seq===upstreamRecoverySeq&&cm.upstreamDomain?.domain===domain)showUpstreamMessage(error.name==='AbortError'?'检测超时，请查看同步状态后再试；未清空历史数据。':error.message,true);
  }finally{
    clearTimeout(timeout);
    if(seq===upstreamRecoverySeq){upstreamRecoveryAbort=null;renderUpstreamRecoveryRows()}
  }
}

function upstreamBalanceSummary(accounts){
  const excluded=accounts.filter(domain=>domain.upstream?.exclude_from_balance_summary===true);
  const included=accounts.filter(domain=>domain.upstream?.exclude_from_balance_summary!==true);
  const known=included.filter(domain=>window.channelDataStatus.balanceSnapshot(domain.upstream).known);
  const unverified=known.filter(domain=>!window.channelDataStatus.balanceSnapshot(domain.upstream).verified);
  return {known,excluded,unverified,missing:included.length-known.length,total:known.reduce((sum,domain)=>sum+Number(domain.upstream.balance_usd),0)};
}

function domainSections(domains,total,filtered,costBases){
  if(!domains.length)return '<div class="cm-domain-list"><div class="cm-empty"><b>当前筛选没有匹配渠道</b><p>请重置筛选条件或更换日期范围。</p></div></div>';
  // Retirement is an explicit no-renewal decision, independent of channel
  // routing status or filtered children. Keep all historical spend and balances.
  const active=domains.filter(domain=>domain.retiring!==true);
  const retired=domains.filter(domain=>domain.retiring===true);
  const section=(items,isRetired,offset)=>items.length?`<section class="cm-channel-section${isRetired?' is-disabled':''}" aria-label="${isRetired?'已停用渠道':'未停用渠道'}"><div class="cm-channel-section-head"><h4>${isRetired?'已停用渠道':'未停用渠道'} <span>${nfmt(items.length)} 个上游</span></h4><p>${isRetired?'已标记“停止使用”，不再充值续费；可继续消耗余量，余额、账单同步及历史消费仍保留。':'日常余额及充值评估区；未标记“停止使用”的上游均在此显示，与渠道启用或禁用状态无关。'}</p></div><div class="cm-domain-list">${items.map((domain,index)=>domainCard(domain,offset+index,total,filtered,costBases)).join('')}</div></section>`:'';
  return section(active,false,0)+section(retired,true,active.length);
}

// 充值提醒不跟站点筛选走：余额两站共用，只看一个站点时也不能漏。
function allSiteDomains(domains){
  if(!hkOn()||!cm.filters.site)return domains;
  const site=cm.filters.site;cm.filters.site='';
  try{return filteredDomains()}finally{cm.filters.site=site}
}
function render(){
  if(!cm.report)return;
  const domains=filteredDomains();
  const filteredUsage=zero(),filteredHK=zero(),channels=[],hkCurrent=domains.flatMap(d=>d.hk_channels||[]).filter(ch=>ch.current);
  domains.forEach(domain=>{add(filteredUsage,domain.usage);add(filteredHK,domain.usageHK);domain.vendors.forEach(v=>channels.push(...v.channels))});
  const configuredDomains=domains.filter(d=>d.configured).length,currentChannels=channels.filter(ch=>ch.current),enabled=currentChannels.filter(ch=>+ch.status===1).length;
  const unconfigured=domains.filter(d=>d.key==='special:unconfigured').flatMap(d=>d.vendors.flatMap(v=>v.channels)).filter(ch=>ch.current).length;
  const historical=channels.filter(ch=>!ch.current).length,filtered=filtersActive();
  const hkSite=hkOn()&&cm.filters.site==='hk';
  const allUsage=(hkSite?cm.report.hk.usage:cm.report.summary?.usage)||zero();
  const share=metric(allUsage)>0?metric(hkSite?filteredHK:filteredUsage)/metric(allUsage)*100:0;
  // 上游账单和余额都按归并后的主域名账户计算，不从分组或渠道
  // 明细反向求和，避免同一渠道关联多个服务分组时被重复累计。
  const upstreamAccountComparable=upstreamAccountScopeComparable();
  const upstreamConfiguredAccounts=domains.filter(domain=>domain.upstream?.configured);
  const upstreamAccounts=upstreamConfiguredAccounts.filter(domain=>domain.upstream?.usage_sync_enabled);
  const costBases=upstreamCostBases(domains);
  const upstreamUsageDomains=upstreamAccounts.filter(domain=>domain.upstream_usage?.available);
	const trustedUsageDomains=upstreamUsageDomains.filter(domain=>presentedBusinessCost(domain.upstream_usage,false,costBases.cost).available);
	const adjustedUsageDomains=upstreamUsageDomains.filter(domain=>presentedBusinessCost(domain.upstream_usage,true,costBases.adjusted).available);
  const balanceSummary=upstreamBalanceSummary(upstreamConfiguredAccounts);
  const upstreamBalanceDomains=balanceSummary.known,upstreamBalance=balanceSummary.total;
  const upstreamSpendValue=upstreamAggregateLabel(trustedUsageDomains,false,costBases.cost);
  const adjustedUpstreamSpendValue=upstreamAggregateLabel(adjustedUsageDomains,true,costBases.adjusted);
  const upstreamSpendLabel=upstreamAccountComparable?upstreamSpendValue:'—';
  const adjustedUpstreamSpendLabel=upstreamAccountComparable?adjustedUpstreamSpendValue:'—';
  const dailyBillCount=upstreamAccounts.filter(domain=>window.channelDataStatus.billView(domain).daily).length;
	const upstreamScopeLabel=upstreamAccountComparable?`当前查询区间 · 已取得 ${trustedUsageDomains.length}/${upstreamAccounts.length} 个账户 · ${costBases.cost==='business'?'已扣配置内部账号':'账单口径，含内部测试用量'}${dailyBillCount?` · ${dailyBillCount} 个自然日账单另见下方，不计入本汇总`:''}`:'上游账户金额不按渠道/分组拆分';
  const exact=cm.economics?.totals||null,exactCoverage=cm.economics?.coverage||null;
  const exactKPIs=exact?`<article class="economics"><small>精确修正成本</small><b>${economicsMoneyLabel(exact.corrected_cost,exact.corrected_cost_known)}</b><span>${esc(economicsCoverageLabel(exactCoverage))}</span></article><article class="economics ${exact.profit_known?'':'warn'}"><small>精确毛利润</small><b>${economicsMoneyLabel(exact.profit,exact.profit_known)}</b><span>白名单域名 · 不随前端筛选重算</span></article><article class="economics ${exact.profit_known?'':'warn'}"><small>精确毛利率</small><b>${exact.profit_known?esc(exact.margin_display||'不可判定'):'不可判定'}</b><span>${exact.profit_known?'证据已闭合':esc(economicsReason(exact.unknown_reason))}</span></article>`:'';
  const summary=$('cmSummary');
  if(summary){summary.innerHTML=`${attentionPanel(allSiteDomains(domains))}<section class="cm-kpis">
    <article><small>已配置主域名</small><b>${nfmt(configuredDomains)}</b><span>当前显示 ${nfmt(domains.length)} 个归并项</span></article>
    ${hkSite?`<article><small>当前实际渠道</small><b>${nfmt(hkCurrent.length)}</b><span>仅香港站${hkCurrent.some(ch=>+ch.status===-1)?' · 状态未同步':` · ${nfmt(hkCurrent.filter(ch=>+ch.status===1).length)} 启用 · ${nfmt(hkCurrent.filter(ch=>+ch.status!==1).length)} 停用`}</span></article>`:`<article><small>当前实际渠道</small><b>${nfmt(currentChannels.length)}</b><span>${nfmt(enabled)} 启用 · ${nfmt(currentChannels.length-enabled)} 停用${historical?' · '+nfmt(historical)+' 历史':''}${hkCurrent.length?` · 香港站另有 ${nfmt(hkCurrent.length)} 个`:''}</span></article>`}
    <article class="${unconfigured?'warn':''}"><small>未归并渠道</small><b>${nfmt(unconfigured)}</b><span>${unconfigured?'尚未配置主地址':'当前渠道均已归并'}</span></article>
	<article><small>渠道请求数</small>${siteTotal(filteredUsage,filteredHK,'requests',nfmt,`${esc(cm.report.meta.from)} 至 ${esc(cm.report.meta.to)}`)}</article>
	<article><small>区间 Tokens</small>${siteTotal(filteredUsage,filteredHK,'tokens',compact,'prompt + completion')}</article>
	<article class="accent"><small>用户侧消费</small>${siteTotal(filteredUsage,filteredHK,'cost_usd',usd,'当前查询区间 · 用户消费金额')}</article>
    <article class="upstream"><small>${costBases.cost==='business'?'区间上游消费汇总':'区间上游账单消费汇总'}</small><b>${upstreamSpendLabel}</b><span>${esc(upstreamScopeLabel)}</span></article>
		<article class="adjusted"><small>上游修正成本汇总</small><b>${adjustedUpstreamSpendLabel}</b><span>${esc(upstreamAccountComparable?adjustedCostSummary(upstreamAccounts,costBases.adjusted):'上游账户金额不按渠道/分组拆分')} · ${costBases.adjusted==='business'?'已扣配置内部账号':'账单口径，含内部测试成本'} · 按历史充值比例修正</span></article>
    <article class="balance"><small>上游当前余额汇总</small><b>${upstreamBalanceDomains.length?usd(upstreamBalance):'—'}</b><span>最近余额快照合计${balanceSummary.unverified.length?` · ${balanceSummary.unverified.length} 个待更新/核验`:''}${balanceSummary.missing?` · ${balanceSummary.missing} 个未取得`:''}${balanceSummary.excluded.length?' · 自有站点余额不计入':''}</span></article>
    ${exactKPIs}
    ${filtered?`<article><small>筛选${esc(metricLabel())}占比</small><b>${metric(allUsage)>0?share.toFixed(1)+'%':'—'}</b><span>相对当前日期${hkOn()?(hkSite?'香港站':'主站'):''}全部渠道</span></article>`:''}
  </section>${window.channelDataStatus.note(cm.report)}`;
    const kpis=summary.querySelector('.cm-kpis');
    if(kpis){
      const count=kpis.children.length;
      kpis.dataset.count=String(count);
      kpis.style.setProperty('--cm-kpi-columns',String(Math.max(1,Math.ceil(count/2))));
    }
    summary.removeAttribute('aria-busy')}
  $('cmBody').innerHTML=`<section class="cm-list-head"><div><h3>渠道列表</h3><p>共 ${nfmt(domains.length)} 个归并项 · ${esc(domainSortDescription())}，展开后直接查看服务分组及实际渠道。</p></div><div class="cm-fresh"><small>数据截至 ${esc(shortDateTime(cm.report.meta.data_until))}</small></div></section>
  ${cm.report.hk?.message?`<div class="lc-notes" role="status">${esc(cm.report.hk.message)}</div>`:''}${domainSections(domains,{...filteredUsage,hk:filteredHK},filtered,costBases)}`;
  window.tokenMeterRiskLabels?.($('cmBody'),Number(cm.report.meta.from_ts),Math.min(Number(cm.report.meta.to_ts),Number(cm.report.meta.data_until)));
}

document.addEventListener('DOMContentLoaded',()=>{if($('tab-channels')&&!cm.inited)init()});
})();
