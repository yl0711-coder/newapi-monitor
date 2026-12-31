(function(){
'use strict';

const ST_HEADERS={
  sync:{title:'数据同步状态',subtitle:'全历史、实时 Tail、渠道、稳定性、备份与本地存储的统一健康视图',icon:'sync'},
  usage:{title:'用户用量',subtitle:'客户余额、每日消费、成员矩阵与用量明细',icon:'users'},
  referral:{title:'代理商管理',subtitle:'推广伙伴、客户关联、分账配置与收入明细',icon:'finance'},
  'group-governance':{title:'分组治理',subtitle:'倍率 · 渠道 · 用户 · 令牌 · 订阅引用的只读审计',icon:'groups'},
  stability:{title:'稳定性报表',subtitle:'历史日志推断 · 问题样本 · 入口旁路观察',icon:'shield'},
  channels:{title:'渠道管理',subtitle:'主域名归并 · 厂商 / 实际渠道 / 服务分组 · 使用排行',icon:'globe'},
  finance:{title:'经营核算',subtitle:'用户侧消耗 · 修正上游成本 · 贡献毛利 · 数据覆盖',icon:'finance'},
  model:{title:'模型监控',subtitle:'分钟级实时状态、告警、SLO、稳定性与响应耗时',icon:'activity'},
  capacity:{title:'容量规划',subtitle:'RPM / TPM · 日志稳定率 · 分组与渠道负载 · 服务资源同轴观察',icon:'capacity'},
  'model-statistics':{title:'模型统计',subtitle:'模型请求统计 · 渠道 / 实际服务分组 / 模型首字耗时',icon:'model-statistics'},
  anomalies:{title:'异常监控',subtitle:'Token 异常与事故事实',icon:'alert'},
  'customer-health':{title:'客户维护',subtitle:'客户日志记录、稳定率、主要模型与责任线索',icon:'heart'},
  // 缺这条会走第 22 行的 ||ST_HEADERS.usage 兜底，顶部标题错显成"用户用量"。
  // 新增 tab 时必须同步加，否则页面标题静默串台。
  'usage-logs':{title:'使用日志',subtitle:'通用日志 · 与 new-api 管理员使用日志一致 · 只读查询 new-api 从库',icon:'logs'},
  logchain:{title:'客户排障',subtitle:'逐条请求 · 客户 / 令牌 / 分组 / 模型 · 渠道 → 上游主域名 · 上游返回原文',icon:'search'},
  seedance:{title:'API 验收与诊断',subtitle:'Seedance · 交付记录、故障证据与单任务复测',icon:'search'},
  'alert-center':{title:'问题预警',subtitle:'四区业务规则与事件记录',icon:'alert'},
  alerts:{title:document.body?.dataset?.center==='on'?'前置错误':'问题预警',subtitle:'未到达任何渠道的请求 · 哪个客户、请求什么、为什么被拒',icon:'alert'}
};
const ST_ICONS={
  logs:'<svg viewBox="0 0 24 24"><path d="M14 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9z"/><path d="M14 3v6h6M8 13h8M8 17h5"/></svg>',
  sync:'<svg viewBox="0 0 24 24"><path d="M20 7h-6V1"/><path d="M4 17h6v6"/><path d="M20 7a8 8 0 0 0-13.7-3.6L4 5.7M4 17a8 8 0 0 0 13.7 3.6l2.3-2.3"/></svg>',
  users:'<svg viewBox="0 0 24 24"><path d="M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="M22 21v-2a4 4 0 0 0-3-3.87M16 3.13a4 4 0 0 1 0 7.75"/></svg>',
  groups:'<svg viewBox="0 0 24 24"><circle cx="6" cy="6" r="2"/><circle cx="18" cy="6" r="2"/><circle cx="12" cy="18" r="2"/><path d="M8 7.2l3 8.2M16 7.2l-3 8.2M8 6h8"/></svg>',
  shield:'<svg viewBox="0 0 24 24"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z"/><path d="m9 12 2 2 4-4"/></svg>',
  globe:'<svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M3 12h18M12 3a15 15 0 0 1 0 18M12 3a15 15 0 0 0 0 18"/></svg>',
  finance:'<svg viewBox="0 0 24 24"><path d="M4 3h16v18H4z"/><path d="M8 7h8M8 11h2M14 11h2M8 15h2M14 15h2M8 19h2M14 19h2"/></svg>',
  activity:'<svg viewBox="0 0 24 24"><polyline points="22 12 18 12 15 21 9 3 6 12 2 12"/></svg>',
  chart:'<svg viewBox="0 0 24 24"><path d="M3 3v18h18"/><path d="m7 16 4-5 4 3 5-7"/></svg>',
  capacity:'<svg viewBox="0 0 24 24"><path d="M4 19V9M10 19V5M16 19v-8M22 19V3"/><path d="M2 19h22"/></svg>',
  'model-statistics':'<svg viewBox="0 0 24 24"><path d="M4 19V5M4 19h17"/><path d="m7 15 3-4 3 2 5-6"/></svg>',
  heart:'<svg viewBox="0 0 24 24"><path d="M20.8 4.6a5.5 5.5 0 0 0-7.8 0L12 5.7l-1-1.1a5.5 5.5 0 0 0-7.8 7.8L12 21l8.8-8.6a5.5 5.5 0 0 0 0-7.8z"/></svg>',
  search:'<svg viewBox="0 0 24 24"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/><path d="M11 8v3"/><path d="M11 14h.01"/></svg>',
  alert:'<svg viewBox="0 0 24 24"><path d="M12 9v4"/><path d="M12 17h.01"/><path d="M10.3 3.9 2 18a2 2 0 0 0 1.7 3h16.6a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z"/></svg>'
};

window.monitorShellSetTab=function(name){
  const h=ST_HEADERS[name]||ST_HEADERS.usage;
  const title=document.getElementById('monitorPageTitle');
  const sub=document.getElementById('monitorPageSubtitle');
  const icon=document.getElementById('monitorPageIcon');
  if(title)title.textContent=h.title;
  if(sub)sub.textContent=h.subtitle;
  if(icon)icon.innerHTML=ST_ICONS[h.icon]||'';
};

// 桌面侧栏只改变 Monitor 的可用内容宽度，不参与任何页面的数据状态。
// 记住管理员自己的显示偏好；移动端仍使用既有的顶部 Tab。
(function initMonitorSidebar(){
  const shell=document.querySelector('.monitor-shell');
  const button=document.getElementById('monitorSidebarToggle');
  if(!shell||!button)return;
  // 展开时已有可见文字，不重复显示 tooltip；收起后由 CSS 在持续悬停
  // 1 秒时读取 data-nav-tooltip。移除原生 title，避免浏览器立即弹出。
  shell.querySelectorAll('.monitor-sidebar .monitor-nav .tab').forEach(item=>{
    const text=(item.querySelector('.monitor-nav-label')?.textContent||item.getAttribute('title')||'').trim();
    if(!text)return;
    item.dataset.navTooltip=text;
    item.setAttribute('aria-label',text);
    item.removeAttribute('title');
  });
  let saved=false;
  try{saved=localStorage.getItem('nexusapi-monitor-sidebar-collapsed')==='1'}catch(e){}
  const apply=collapsed=>{
    shell.classList.toggle('sidebar-collapsed',collapsed);
    shell.querySelectorAll('.monitor-sidebar .monitor-nav .tab').forEach(item=>{
      const tooltip=item.dataset.navTooltip||'';
      if(collapsed&&tooltip)item.setAttribute('title',tooltip);
      else item.removeAttribute('title');
    });
    button.setAttribute('aria-expanded',String(!collapsed));
    button.setAttribute('aria-label',collapsed?'展开侧边栏':'收起侧边栏');
    button.title=collapsed?'展开侧边栏':'收起侧边栏';
    const label=button.querySelector('span');if(label)label.textContent=collapsed?'展开侧边栏':'收起侧边栏';
    try{localStorage.setItem('nexusapi-monitor-sidebar-collapsed',collapsed?'1':'0')}catch(e){}
    // 等 CSS 宽度过渡结束后统一通知 ECharts 及表格重新测量。
    setTimeout(()=>window.dispatchEvent(new Event('resize')),220);
  };
  apply(saved);
  button.addEventListener('click',()=>apply(!shell.classList.contains('sidebar-collapsed')));
})();

const st={inited:false,loaded:false,view:'history',layer:'delivery',hours:24,days:7,custom:null,preset:'',filters:{vendor:'',group:'',channel:'',model:''},allFilters:null,report:null,reportKey:'',abort:null,reportPromise:null,reportPromiseKey:'',problemAbort:null,drawerAbort:null,edgeAbort:null,edgeReport:null,generation:0,detailPromises:new Map(),detailControllers:new Map(),detailLoading:new Set(),expanded:new Set(),chart:null,drawerChart:null,edgeChart:null,drawer:null,drawerTab:'run',lastFocus:null};
const $=id=>document.getElementById(id);
const esc=s=>String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const nfmt=n=>(+n||0).toLocaleString('zh-CN');
const compact=n=>{n=+n||0;const a=Math.abs(n);for(const [d,u] of [[1e9,'B'],[1e6,'M'],[1e3,'k']])if(a>=d)return (n/d>=100?(n/d).toFixed(0):(n/d).toFixed(1)).replace(/\.0$/,'')+u;return nfmt(n)};
const pct=v=>v==null?'—':(+v).toFixed(2)+'%';
const usd=v=>'$'+(+v||0).toFixed(2);
const bytes=v=>{v=+v||0;for(const [d,u] of [[1073741824,'GB'],[1048576,'MB'],[1024,'KB']])if(v>=d)return (v/d).toFixed(v/d>=100?0:1)+' '+u;return nfmt(v)+' B'};
const dateTime=ts=>ts?new Date(ts*1000).toLocaleString('zh-CN',{hour12:false,timeZone:'Asia/Shanghai'}):'—';
const age=sec=>sec==null||sec<0?'—':sec<90?Math.round(sec)+' 秒':sec<5400?Math.round(sec/60)+' 分钟':(sec/3600).toFixed(1)+' 小时';
const health=m=>m&&m.health||'nosample';
const delta=v=>v==null?'环比 —':`环比 ${v>=0?'+':''}${(+v).toFixed(2)} pp`;
const deltaClass=v=>v==null?'':v>=0?'up':'down';
const bucketLabel=sec=>sec>=86400?`${sec/86400} 天/格`:sec>=3600?`${sec/3600} 小时/格`:`${Math.round(sec/60)} 分钟/格`;
const encodeNav=value=>btoa(unescape(encodeURIComponent(JSON.stringify(value))));
const cstDate=ts=>{const p=new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',year:'numeric',month:'2-digit',day:'2-digit'}).formatToParts(new Date(ts*1000));const v=t=>p.find(x=>x.type===t)?.value||'';return `${v('year')}-${v('month')}-${v('day')}`};
const stPresetRange=(preset,now=Date.now())=>{
  const ts=Math.floor(now/1000),today=cstDate(ts);
  if(preset==='today')return {from:today,to:today};
  if(preset==='yesterday'){const day=cstDate(ts-86400);return {from:day,to:day}}
  const weekday=new Intl.DateTimeFormat('en-US',{timeZone:'Asia/Shanghai',weekday:'short'}).format(new Date(now));
  const sinceMonday=({Mon:0,Tue:1,Wed:2,Thu:3,Fri:4,Sat:5,Sun:6})[weekday]??0;
  return {from:cstDate(ts-sinceMonday*86400),to:today};
};

function queryParams(extra){
  const q=new URLSearchParams();
  if(st.custom){q.set('from',st.custom.from);q.set('to',st.custom.to)}
  else if(st.hours){q.set('hours',String(st.hours))}
  else q.set('days',String(st.days));
  for(const [k,v] of Object.entries(st.filters))if(v)q.set(k,v);
  if(extra)for(const [k,v] of Object.entries(extra))if(v!=null&&v!=='')q.set(k,String(v));
  return q;
}
function loading(el,text){if(el)el.innerHTML=`<div class="stability-loading"><i class="stability-spinner"></i><span>${esc(text||'正在读取本地稳定性汇总…')}</span></div>`}
function errorBox(el,message){if(el)el.innerHTML=`<div class="stability-empty"><b>数据暂时无法读取</b><p>${esc(message||'请稍后重试。其他 Monitor 页面不受影响。')}</p></div>`}

window.stabilityActivate=function(){
  if(!st.inited)init();
  const changed=applyNavigationContext();
  if(!st.loaded||changed)loadReport();
  probeEdge();
  setTimeout(resize,80);
};
// 抽屉打开时会锁住 body 滚动。跨页导航不会经过抽屉的关闭按钮，因此离开稳定性页
// 必须主动收尾；否则目标页虽然已经显示，document.body 仍保持 overflow:hidden。
window.stabilityDeactivate=function(){if(st.drawer)closeDrawer(false)};
window.stabilityOpen=function(context){window.monitorNavigate?.('stability',context||{})};
function applyNavigationContext(){
  const c=window.monitorNavigationContext?.()||{};let changed=false;
  if(!Object.keys(c).length)return false;
  const next={vendor:c.vendor||'',group:c.group||'',channel:c.channel||'',model:c.model||''};
  for(const key of Object.keys(next))if(st.filters[key]!==next[key]){st.filters[key]=next[key];changed=true}
  if(c.from&&c.to){const custom={from:c.from,to:c.to};if(!st.custom||st.custom.from!==custom.from||st.custom.to!==custom.to||st.preset!=='custom'||st.hours){st.custom=custom;st.hours=0;st.preset='custom';changed=true}}
  else if(+c.hours>0&&(st.hours!==+c.hours||st.custom||st.preset)){st.hours=+c.hours;st.custom=null;st.preset='';changed=true}
  else if(+c.days>0&&(st.days!==+c.days||st.hours||st.custom||st.preset)){st.days=+c.days;st.hours=0;st.custom=null;st.preset='';changed=true}
  syncRange();return changed;
}
function resize(){if(st.chart)st.chart.resize();if(st.drawerChart)st.drawerChart.resize();if(st.edgeChart)st.edgeChart.resize()}

function init(){
  st.inited=true;
  document.querySelectorAll('[data-stability-view]').forEach(b=>b.addEventListener('click',()=>setView(b.dataset.stabilityView)));
  document.querySelectorAll('[data-stability-hours]').forEach(b=>b.addEventListener('click',()=>{st.hours=+b.dataset.stabilityHours;st.custom=null;st.preset='';$('stCustomRange')?.classList.remove('show');syncRange();reloadActiveLayer()}));
  document.querySelectorAll('[data-stability-days]').forEach(b=>b.addEventListener('click',()=>{st.days=+b.dataset.stabilityDays;st.hours=0;st.custom=null;st.preset='';$('stCustomRange')?.classList.remove('show');syncRange();reloadActiveLayer()}));
  document.querySelectorAll('[data-stability-preset]').forEach(b=>b.addEventListener('click',()=>{st.hours=0;st.preset=b.dataset.stabilityPreset;st.custom=stPresetRange(st.preset);$('stCustomRange')?.classList.remove('show');syncRange();reloadActiveLayer()}));
  $('stCustomToggle')?.addEventListener('click',()=>{$('stCustomRange')?.classList.toggle('show')});
  $('stCustomApply')?.addEventListener('click',()=>{const from=$('stCustomFrom')?.value,to=$('stCustomTo')?.value;if(!from||!to||from>to){alert('请选择正确的开始和结束日期');return}st.hours=0;st.custom={from,to};st.preset='custom';syncRange();reloadActiveLayer()});
  document.querySelectorAll('[data-stability-layer]').forEach(b=>b.addEventListener('click',()=>setLayer(b.dataset.stabilityLayer)));
  for(const id of ['stVendor','stGroup','stChannel','stModel'])$(id)?.addEventListener('change',()=>{readFilters();reloadActiveLayer()});
  $('stFilterReset')?.addEventListener('click',()=>{st.filters={vendor:'',group:'',channel:'',model:''};renderFilterOptions();reloadActiveLayer()});
  $('stRefresh')?.addEventListener('click',loadReport);
  $('stProblemRefresh')?.addEventListener('click',loadProblems);
  // 分组列表由 renderReport 动态创建，事件必须委托到稳定存在的父容器。
  $('stDeliveryBody')?.addEventListener('click',groupClick);
  $('stDeliveryBody')?.addEventListener('keydown',e=>{if((e.key==='Enter'||e.key===' ')&&e.target.matches('[data-st-group]')){e.preventDefault();groupClick(e)}});
  $('stDrawerMask')?.addEventListener('click',closeDrawer);
  $('stDrawerClose')?.addEventListener('click',closeDrawer);
  document.querySelectorAll('[data-st-drawer-tab]').forEach(b=>b.addEventListener('click',()=>{st.drawerTab=b.dataset.stDrawerTab;renderDrawer()}));
  document.addEventListener('keydown',e=>{if(e.key==='Escape'&&st.drawer)closeDrawer()});
  window.addEventListener('resize',resize);
  window.addEventListener('monitor:navigate',e=>{if(e.detail?.tab==='stability'&&applyNavigationContext())loadReport()});
  syncRange();setLayer('delivery');setView('history');
}
function setView(view){
  if(st.drawer)closeDrawer();
  st.view=view;
  document.querySelectorAll('[data-stability-view]').forEach(b=>b.classList.toggle('active',b.dataset.stabilityView===view));
  if($('stHistoryView'))$('stHistoryView').hidden=view!=='history';
  if($('stProblemView'))$('stProblemView').hidden=view!=='problems';
  if(view==='problems')loadProblems();else setTimeout(resize,60);
}
function setLayer(layer){
  const button=document.querySelector(`[data-stability-layer="${layer}"]`);if(button?.disabled)return;
  st.layer=layer;
  document.querySelectorAll('[data-stability-layer]').forEach(b=>b.classList.toggle('active',b.dataset.stabilityLayer===layer));
  if($('stDeliveryLayer'))$('stDeliveryLayer').hidden=layer!=='delivery';
  if($('stEdgeLayer'))$('stEdgeLayer').hidden=layer!=='edge';
  if(layer==='delivery')setTimeout(resize,60);else loadEdge();
}
function syncRange(){document.querySelectorAll('[data-stability-hours]').forEach(b=>b.classList.toggle('active',!st.custom&&+b.dataset.stabilityHours===st.hours));document.querySelectorAll('[data-stability-days]').forEach(b=>b.classList.toggle('active',!st.custom&&!st.hours&&+b.dataset.stabilityDays===st.days));document.querySelectorAll('[data-stability-preset]').forEach(b=>b.classList.toggle('active',b.dataset.stabilityPreset===st.preset));$('stCustomToggle')?.classList.toggle('active',st.preset==='custom')}
function readFilters(){st.filters={vendor:$('stVendor')?.value||'',group:$('stGroup')?.value||'',channel:$('stChannel')?.value||'',model:$('stModel')?.value||''}}
function reloadActiveLayer(){if(st.view==='problems')loadProblems();else if(st.layer==='edge')loadEdge();else loadReport()}

async function probeEdge(){
  const button=document.querySelector('[data-stability-layer="edge"]');if(!button)return;
  try{
    const res=await fetch('/stability/edge?'+queryParams(),{headers:{Accept:'application/json'}});if(!res.ok)return;
    const d=await res.json();
    button.disabled=!d.enabled;
    button.title=d.enabled?'查看 Nginx 入口层客观汇总':'Nginx 旁路聚合未启用';
    const title=button.querySelector('b'),small=button.querySelector('small');
    if(title)title.textContent=d.enabled?'入口与平台':'入口与平台（尚未接入）';
    if(small)small.textContent=d.enabled?'Nginx access · 节点 / HTTP / 耗时':'Nginx access · 默认关闭';
    if(d.enabled)st.edgeReport=d;
  }catch(e){}
}

async function loadEdge(){
  if(st.edgeAbort)st.edgeAbort.abort();st.edgeAbort=new AbortController();loading($('stEdgeLayer'),'正在读取本地 Nginx 分钟聚合…');
  try{
    const res=await fetch('/stability/edge?'+queryParams(),{headers:{Accept:'application/json'},signal:st.edgeAbort.signal});
    if(res.status===401){location.href='/login';return}const d=await res.json();if(!res.ok)throw new Error(d.error||`HTTP ${res.status}`);
    st.edgeReport=d;renderEdge(d);
  }catch(e){if(e.name!=='AbortError')errorBox($('stEdgeLayer'),e.message)}
}

function edgeRows(rows){return (rows||[]).map(r=>`<div class="stability-model-row"><b>${esc(r.name||'—')}</b><span>${nfmt(r.requests)} 请求</span><small>4xx ${nfmt(r.status_4xx)} · 5xx ${nfmt(r.status_5xx)}</small><small>平均 ${(+r.avg_ms||0).toFixed(0)} ms</small></div>`).join('')||'<div class="stability-empty"><p>当前范围无数据</p></div>'}
const EDGE_ERROR_LABELS={upstream_timeout:'上游响应超时',upstream_connect_failed:'上游连接失败',upstream_closed:'上游提前断开',upstream_tls:'上游 TLS',client_closed:'客户端提前断开',worker_capacity:'Nginx 容量',resolver:'域名解析',rate_limited:'入口限流',request_body:'请求体',other_error:'其他 Nginx 错误'};
function edgeErrorRows(rows){return (rows||[]).map(r=>`<div class="stability-model-row"><b>${esc(EDGE_ERROR_LABELS[r.category]||r.category)}</b><span>${nfmt(r.count)} 次</span><small>级别 ${esc(r.severity||'—')}</small><small>节点侧分类聚合</small></div>`).join('')||'<div class="stability-empty"><p>当前范围没有纳入分类的 Nginx error 事件</p></div>'}
function edgeSourceRows(rows,label){return (rows||[]).map(x=>`<div class="stability-model-row"><b>${esc(x.node)} · ${esc(label)}</b><span>${x.status==='ok'?'正常':x.status==='warn'?'需关注':'中断'}</span><small>最新事件 ${dateTime(x.last_event_ts)} · 送达 ${age(x.age_sec)} 前</small><small>${x.backlog_known?'待读 '+bytes(x.backlog_bytes):'日志/待读状态不可读'} · ${x.cursor_discontinuities?`游标不连续 ${nfmt(x.cursor_discontinuities)} 次，最近 ${dateTime(x.last_cursor_discontinuity_at)}`:'游标连续'} · ${x.discarded_lines?`跳过不合法或超窗日志 ${nfmt(x.discarded_lines)} 行，最近 ${dateTime(x.last_discarded_at)}`:'未跳过日志'}</small></div>`).join('')}
function renderEdge(d){
  const el=$('stEdgeLayer');if(!el)return;if(!d.enabled){el.innerHTML='<div class="stability-panel"><div class="stability-empty"><b>Nginx 旁路聚合未启用</b><p>该能力默认关闭，不影响其他 Monitor 功能。</p></div></div>';return}
  const s=d.summary||{},sources=d.sources||[];
  el.innerHTML=`<div class="stability-advice-pending"><b>口径边界：</b>access log 只上传脱敏分钟事实；error log 只上传有限类别、严重级别和分钟计数，原文/IP/URL/upstream 地址均不离开节点。请求级关联只使用经 HMAC 的 Request ID，error 分类不能冒充单请求证据。当前保留 ${nfmt(d.retention_days||7)} 天。</div>`
    +`<section class="stability-kpis"><article class="stability-kpi"><small>入口请求</small><b>${nfmt(s.requests)}</b><em>${esc(d.from||'—')} 至 ${esc(d.to||'—')}</em></article><article class="stability-kpi"><small>HTTP 4xx / 5xx</small><b class="${s.status_5xx?'bad':''}">${nfmt(s.status_4xx)} / ${nfmt(s.status_5xx)}</b><em>客观状态码，不自动归因</em></article><article class="stability-kpi"><small>入口 P95 / P99</small><b>${s.latency_coverage?`${nfmt(s.p95_request_ms)} / ${nfmt(s.p99_request_ms)} ms`:'—'}</b><em>直方图覆盖 ${pct(s.latency_coverage)} · 桶上界估算</em></article><article class="stability-kpi"><small>Request ID 携带率</small><b>${pct(s.request_id_coverage)}</b><em>仅“存在”，不是关联成功率 · ${bytes(s.bytes_sent)}</em></article></section>`
    +`<section class="stability-panel"><div class="stability-panel-head"><div><h3>每日入口状态变化</h3><p>折线为 HTTP 5xx 占比，柱形为入口请求量</p></div></div><div id="stEdgeChart" class="stability-chart"></div></section>`
    +`<section class="stability-ranking-grid"><article class="stability-panel"><div class="stability-panel-head"><div><h3>路径汇总</h3><p>路径已在节点侧归一化，不含 query</p></div></div>${edgeRows(d.routes)}</article><article class="stability-panel"><div class="stability-panel-head"><div><h3>节点汇总</h3><p>用于判断异常是否集中在单一入口节点</p></div></div>${edgeRows(d.nodes)}</article></section>`
    +`<section class="stability-panel"><div class="stability-panel-head"><div><h3>Nginx error 分类</h3><p>节点级旁证，不做时间邻近的伪精确请求关联</p></div></div>${edgeErrorRows(d.errors)}</section>`
    +`<section class="stability-panel"><div class="stability-panel-head"><div><h3>采集器状态</h3><p>access 与 error 使用独立游标/重试；任一链故障不会阻塞另一链。</p></div></div>${edgeSourceRows(sources,'access')+edgeSourceRows(d.error_sources||[],'error')||'<div class="stability-empty"><p>已启用但尚未收到采集器数据</p></div>'}</section>`;
  const chart=$('stEdgeChart');if(!chart||!window.echarts)return;if(st.edgeChart)st.edgeChart.dispose();st.edgeChart=echarts.init(chart);const rows=d.daily||[];
  st.edgeChart.setOption({animation:false,grid:{left:50,right:55,top:28,bottom:38},tooltip:{trigger:'axis'},xAxis:{type:'category',data:rows.map(x=>x.date.slice(5)),axisLabel:{color:'#7e8a9f'},axisLine:{lineStyle:{color:'#354055'}}},yAxis:[{type:'value',axisLabel:{color:'#7e8a9f',formatter:'{value}%'},splitLine:{lineStyle:{color:'#283143'}}},{type:'value',axisLabel:{color:'#657188'},splitLine:{show:false}}],series:[{name:'5xx占比',type:'line',smooth:.2,data:rows.map(x=>x.requests?+(x.status_5xx/x.requests*100).toFixed(3):null),lineStyle:{width:2,color:'#e45b69'},itemStyle:{color:'#e45b69'}},{name:'请求量',type:'bar',yAxisIndex:1,data:rows.map(x=>x.requests),barMaxWidth:20,itemStyle:{color:'rgba(79,153,229,.28)'}}]});
}

function loadReport(){
  const reportKey=queryParams().toString();
  const promise=(async()=>{
    if(st.drawer)closeDrawer();
    const generation=++st.generation;
    for(const controller of st.detailControllers.values())controller.abort();
    st.detailControllers.clear();st.detailPromises.clear();st.detailLoading.clear();
    // 新报表不携带分组详情，同步收起旧展开项，避免留下无法自动加载的空展开状态。
    st.expanded.clear();
    if(st.abort)st.abort.abort();st.abort=new AbortController();loading($('stDeliveryBody'));
    try{
      const res=await fetch('/stability/report?'+queryParams(),{headers:{Accept:'application/json'},signal:st.abort.signal});
      if(res.status===401){location.href='/login';return}
      const d=await res.json();if(!res.ok)throw new Error(d.error||`HTTP ${res.status}`);
      if(d.enabled===false){errorBox($('stDeliveryBody'),'稳定性报表已关闭（MONITOR_STABILITY_ENABLED=false）。');return}
      if(generation!==st.generation)return;
      st.report=d;st.reportKey=reportKey;st.loaded=true;
      // 未筛选响应才能作为完整候选集；切换 7/30/90 天时同步更新，
      // 避免只在新日期范围出现的渠道/模型永久无法选中。
      if(!Object.values(st.filters).some(Boolean))st.allFilters=d.filters;
      if(!st.allFilters)st.allFilters=d.filters;
      renderReport();
    }catch(e){if(e.name!=='AbortError'&&generation===st.generation)errorBox($('stDeliveryBody'),e.message)}
  })();
  st.reportPromise=promise;st.reportPromiseKey=reportKey;
  return promise.finally(()=>{if(st.reportPromise===promise){st.reportPromise=null;st.reportPromiseKey=''}});
}

function renderFilterOptions(){
  const f=st.allFilters||st.report?.filters||{vendors:[],groups:[],channels:[],models:[]};
  setOptions('stVendor',f.vendors||[],st.filters.vendor,'全部厂商',v=>v,v=>v);
  setOptions('stGroup',f.groups||[],st.filters.group,'全部分组',v=>v,v=>v);
  setOptions('stChannel',f.channels||[],st.filters.channel,'全部渠道',v=>String(v.id),v=>`#${v.id} ${v.name}`);
  setOptions('stModel',f.models||[],st.filters.model,'全部模型',v=>v,v=>v);
}
function setOptions(id,rows,value,allLabel,val,label){const el=$(id);if(!el)return;el.innerHTML=`<option value="">${esc(allLabel)}</option>`+rows.map(r=>`<option value="${esc(val(r))}">${esc(label(r))}</option>`).join('');el.value=value;if(el.value!==value){el.value='';const key=id==='stVendor'?'vendor':id==='stGroup'?'group':id==='stChannel'?'channel':'model';st.filters[key]=''}}

function renderReport(){
  const d=st.report;if(!d)return;renderFilterOptions();renderSources(d.meta);const body=$('stDeliveryBody');if(!body)return;
  const cov=d.meta?.data_coverage||{},hasCoverage=typeof cov.complete==='boolean';
  if(!d.summary?.requests){if(st.chart){st.chart.dispose();st.chart=null}const missing=+(cov.effective_missing_hours??cov.missing_hours)||0;const detail=hasCoverage&&cov.latest_hour_pending?'最新完整小时正在汇总，完成后会自动显示。':hasCoverage&&missing?`当前有 ${nfmt(missing)} 个历史小时尚无可展示数据，也可能是所选范围确实没有流量。`:'所选范围内没有纳入历史日志推断口径的请求。';body.innerHTML=`<div class="stability-empty"><b>当前范围没有稳定性数据</b><p>${detail}</p></div>`;return}
  const effective=+(cov.effective_hours??cov.completed_hours)||0,expected=+cov.expected_hours||0,legacy=+cov.legacy_fallback_hours||0,missing=+(cov.effective_missing_hours??cov.missing_hours)||0;
  const frtComplete=cov.frt_complete===true||(cov.frt_complete===undefined&&cov.ttft_complete===true);
  const ttftLabel=hasCoverage?(frtComplete?' · FRT已覆盖（首个数据事件延迟）':` · FRT待补齐（${nfmt((cov.frt_missing_hours??cov.ttft_missing_hours)||0)}小时）`):'';
  const coverageLabel=hasCoverage&&(legacy||missing)
    ?`${nfmt(effective)}/${nfmt(expected)} 小时可展示${legacy?` · ${nfmt(legacy)} 小时为旧口径参考`:''}${missing?` · ${nfmt(missing)} 小时未覆盖`:''}${ttftLabel}`
    :`${esc(d.meta.from)} 至 ${esc(d.meta.to)}${ttftLabel}`;
  body.innerHTML=`<div class="stability-kpi-region"><section class="stability-kpis" id="stKpis"></section></div>
    <section class="stability-panel"><div class="stability-panel-head"><div><h3>每日稳定性变化</h3><p>历史日志推断成功 / 纳入口径请求；无请求或未覆盖日期断线，柱形为每日请求量</p></div><span class="muted">${coverageLabel}</span></div><div id="stTrend" class="stability-chart"></div></section>
    <section class="stability-panel"><div class="stability-panel-head"><div><h3>历史日志推断 · 服务分组</h3><p>仅按中转站历史日志结果推断；展开查看实际承载渠道，不代表用户侧最终感知</p></div><span class="muted">${nfmt(d.groups?.length||0)} 个有流量分组</span></div><div class="stability-group-head"><span>服务分组 / 渠道</span><span>日志推断成功率 / 环比</span><span>时间窄条 · ${bucketLabel(d.meta.timeline_bucket_sec||3600)}</span><span>纳入口径请求 / 占比</span><span>问题 / 问题率</span><span>渠道 / 操作</span></div><div id="stGroupList"></div></section>
    <section class="stability-ranking-grid"><article class="stability-panel"><div class="stability-panel-head"><div><h3>分组与渠道使用量排行</h3><p>按真实请求数排序，识别优先保障对象</p></div></div><div id="stUsageRank" class="stability-rank-list"></div></article><article class="stability-panel"><div class="stability-panel-head"><div><h3>渠道问题排行</h3><p>按问题数排序；数量分布不等于问题归因</p></div></div><div id="stProblemRank" class="stability-rank-list"></div></article></section>`;
  renderKpis(d);renderTrend(d.groups||[]);renderGroups();renderRankings();
  if(d.meta.rows_truncated){body.insertAdjacentHTML('afterbegin','<div class="alert">当前维度数量超过页面安全上限，列表已截断；汇总口径仍以接口返回范围为准。</div>')}
}
function renderSources(meta){
  const s=meta?.sources||{},cov=meta?.data_coverage||{},hasCoverage=typeof cov.complete==='boolean';const el=$('stSourceMini');if(!el)return;
  const problemPending=+s.problem_pending_minutes||0,problemCoverage=+s.problem_coverage_to||0;
  const problemState=problemPending?'wait':problemCoverage?'ok':'wait';
  const problemLabel=problemPending?`积压 ${nfmt(problemPending)} 分钟`:problemCoverage?`至 ${dateTime(problemCoverage)}`:'积累中';
  const migration=s.problem_migration||{},migrationStatus=migration.status||'disabled';
  const migrationVisible=!['disabled','not_required'].includes(migrationStatus);
  const migrationState=migrationStatus==='complete'?'ok':['paused','paused_disabled','error','stalled'].includes(migrationStatus)?'bad':'wait';
  const migrationETA=migration.estimate_status==='observed'&&migration.estimated_seconds!=null?` · 预计剩余 ${age(+migration.estimated_seconds)}`:
    migration.estimate_status==='backoff'?' · 退避中':migration.estimate_status==='blocked'?' · 已暂停':'';
  const migrationLabel=migrationStatus==='complete'?'错误历史重签完成':`错误历史重签 ${(+migration.percent||0).toFixed(1)}%${migrationETA}`;
  const migrationTitle=`原始错误 v5 冷历史迁移；实时错误采集使用独立高优先水位，不受该进度阻塞${migration.last_error?'；最近错误：'+migration.last_error:''}`;
  const nginxStatus=s.nginx_status||(s.nginx_connected?'ok':s.nginx_enabled?'degraded':'disabled');
  const nginxClass=nginxStatus==='ok'?'ok':nginxStatus==='degraded'?'bad':'wait';
  const nginxLabel=nginxStatus==='ok'?`${nfmt(s.nginx_healthy_sources||s.nginx_source_count)}/${nfmt(s.nginx_source_count)} 正常`:nginxStatus==='degraded'?`${nfmt(s.nginx_healthy_sources)}/${nfmt(s.nginx_source_count)} 异常`:'未启用';
  const effective=+(cov.effective_hours??cov.completed_hours)||0,legacy=+cov.legacy_fallback_hours||0,effectiveMissing=+(cov.effective_missing_hours??cov.missing_hours)||0;
  const coverageClass=!hasCoverage||cov.latest_hour_pending?'':effectiveMissing?'wait':'ok';
  const coverageLabel=!hasCoverage?'数据状态未知':cov.latest_hour_pending?`数据 ${nfmt(effective)}/${nfmt(cov.expected_hours)} · 汇总中`:`数据 ${nfmt(effective)}/${nfmt(cov.expected_hours)}${legacy?` · 旧口径 ${nfmt(legacy)}h`:''}${effectiveMissing?` · ${nfmt(effectiveMissing)}h 未覆盖`:''}`;
  const pendingTime=+cov.pending_hour_ts?` ${dateTime(cov.pending_hour_ts)}`:'';
  const coverageTitle=!hasCoverage?'暂未获取小时数据状态':cov.latest_hour_pending?`最新小时${pendingTime} 正常汇总中`:effectiveMissing?'存在历史小时未覆盖，当前统计可能偏低':legacy?`已连续展示；其中 ${nfmt(legacy)} 小时使用升级前口径，v5 重签后将自动替换，不会重复累加`:'所选范围小时数据已完整';
  el.innerHTML=`<span><i></i>${esc(meta?.from||'—')}～${esc(meta?.to||'—')}</span><span title="${coverageTitle}"><i class="${coverageClass}"></i>${coverageLabel}</span><span title="NewAPI 本地采样新鲜度"><i class="${s.newapi_last_ts?'ok':'wait'}"></i>NewAPI ${s.newapi_last_ts?age(s.newapi_data_age_sec):'无数据'}</span><span title="原始错误采集完整覆盖时间；存在积压时问题排行暂不包含未完成分钟"><i class="${problemState}"></i>错误 ${problemLabel}</span>${migrationVisible?`<span title="${esc(migrationTitle)}"><i class="${migrationState}"></i>${esc(migrationLabel)}</span>`:''}<span title="Nginx 允许节点健康数 / 配置节点数"><i class="${nginxClass}"></i>Nginx ${nginxLabel}</span>`;
}
function comparisonPendingText(meta){
  const current=meta?.data_coverage,previous=meta?.comparison_coverage;
  if(current?.provisional_seconds>0)return '当前区间仍在汇总，暂不比较';
  if(current?.complete!==true)return `当前区间覆盖待核验${current?.missing_hours>0?' · 缺少 '+current.missing_hours+' 小时':''}`;
  if(previous?.provisional_seconds>0)return '上一周期仍在汇总，暂不比较';
  return previous?.missing_hours>0?`上一周期小时待补 ${previous.missing_hours} 个`:'对比区间完整性待核验';
}
function stabilityTTFTSummary(metrics, complete){
  // A partial window may already contain a few FRT rows.  Those rows are
  // useful to the sampler, but they must never look like a complete latency
  // distribution in the UI.  Gate every FRT number on the independent
  // coverage proof and on an actual observed denominator.
  const observed=Number(metrics?.frt_observed??metrics?.ttft_observed)||0;
  const ready=complete===true&&observed>0;
  const ms=value=>Number(value)>0?`${nfmt(Math.round(Number(value)))} ms`:'—';
  const quantile=key=>window.MonitorQuantiles.format(metrics?.['frt_'+key+'_ms']??metrics?.['ttft_'+key+'_ms'],metrics?.frt_quantiles_ms?.[key],1,'ms',10000);
  const overRaw=metrics?.frt_over_3s??metrics?.ttft_over_3s;
  const over=ready&&overRaw!==undefined&&overRaw!==null&&Number.isFinite(Number(overRaw))&&Number(overRaw)>=0&&Number(overRaw)<=observed?Number(overRaw):null;
  const overPct=ready&&over!==null&&(metrics?.frt_over_3s_pct??metrics?.ttft_over_3s_pct)!=null?pct(Number(metrics?.frt_over_3s_pct??metrics?.ttft_over_3s_pct)):null;
  const p95=Number(metrics?.frt_p95_ms??metrics?.ttft_p95_ms)||0;
  const percentiles=['p50','p95','p99'].map(key=>({label:key.toUpperCase(),value:ready?quantile(key):'—'}));
  return {
    title:percentiles.map(item=>`${item.label} ${item.value}`).join(' · '),
    percentiles,
    detail:ready?`最大 ${ms(metrics.frt_max_ms??metrics.ttft_max_ms)} · 超3秒 ${over===null?'—':`${nfmt(over)} 次${overPct==null?'':`（${overPct}）`}`}`:'最大 — · 超3秒 —',
    className:ready&&((p95>3000)||(over!==null&&over>0))?'bad':'',
    note:complete===true?(ready?'已覆盖 · 有效样本 '+nfmt(observed)+' 条':'已覆盖 · 无有效样本'):'FRT 覆盖未完整，缺失样本不展示'
  };
}
function stabilityActualWindow(meta){const from=Number(meta?.from_ts)||0,to=Number(meta?.to_ts)||0;if(!(from>0&&to>from))return '时间窗口未知';const f=new Date(from*1000).toLocaleString('zh-CN',{hour12:false,timeZone:'Asia/Shanghai'}),t=new Date(to*1000).toLocaleString('zh-CN',{hour12:false,timeZone:'Asia/Shanghai'});return `${f} 至 ${t}`}
function renderStabilityFRTCard(view,meta){
  return `<article class="stability-kpi stability-frt-kpi"><small>首个数据事件延迟（FRT）</small>
    <dl class="stability-frt-values${view.className==='bad'?' bad':''}">${view.percentiles.map(item=>`<div><dt>${esc(item.label)}</dt><dd>${esc(item.value)}</dd></div>`).join('')}</dl>
    <div class="stability-frt-notes"><em>${esc(view.detail)}</em><em>${esc(view.note)}</em><em>有效窗口 ${esc(stabilityActualWindow(meta))}</em></div></article>`;
}
function renderKpis(d){const s=d.summary,p=d.previous,canCompare=d.meta?.comparison_available===true;const k=$('stKpis');if(!k)return;
  const coverage=d.meta?.data_coverage||{};
  const frtComplete=coverage.frt_complete===true||(coverage.frt_complete===undefined&&coverage.ttft_complete===true);
  const ttft=stabilityTTFTSummary(s,frtComplete);
  k.innerHTML=[
    ['历史日志推断稳定性',pct(s.stability),canCompare?delta(d.delta_pp):'环比待补齐',health(s)],
    ['历史日志请求',nfmt(s.requests),`日志推断成功 ${nfmt(s.success)} · 问题 ${nfmt(s.problems)}`,''],
    ['问题请求',nfmt(s.problems),`异常 ${nfmt(s.anomaly)} · 错误 ${nfmt(s.failed)}`,s.problems?'bad':'good'],
    ['上一周期',d.meta.comparison_available?pct(p.stability):'—',d.meta.comparison_available?`${nfmt(p.requests)} 次请求`:comparisonPendingText(d.meta),'']
  ].map(x=>`<article class="stability-kpi"><small>${x[0]}</small><b class="${x[3]||''}">${x[1]}</b><em>${x[2]}</em></article>`).join('')+renderStabilityFRTCard(ttft,d.meta)}
function aggregateDaily(groups){const by={};for(const g of groups)for(const d of g.daily||[]){const v=by[d.date]||(by[d.date]={date:d.date,success:0,anomaly:0,failed:0,rejected:0,requests:0});v.success+=d.success||0;v.anomaly+=d.anomaly||0;v.failed+=d.failed||0;v.rejected+=d.rejected||0;v.requests+=d.requests||0}return Object.values(by).sort((a,b)=>a.date.localeCompare(b.date)).map(v=>({...v,stability:v.requests?v.success/v.requests*100:null}))}
function renderTrend(groups){const el=$('stTrend');if(!el||!window.echarts)return;const rows=aggregateDaily(groups);if(st.chart)st.chart.dispose();st.chart=echarts.init(el);st.chart.setOption({animation:false,grid:{left:50,right:55,top:28,bottom:38},tooltip:{trigger:'axis',backgroundColor:'#151b27',borderColor:'#39445a',textStyle:{color:'#e5ebf5'},formatter:p=>{const r=rows[p[0]?.dataIndex];return r?`${esc(r.date)}<br>稳定性 ${pct(r.stability)}<br>已路由请求 ${nfmt(r.requests)}<br>问题 ${nfmt(r.anomaly+r.failed)}`:''}},xAxis:{type:'category',data:rows.map(r=>r.date.slice(5)),axisLabel:{color:'#7e8a9f'},axisLine:{lineStyle:{color:'#354055'}}},yAxis:[{type:'value',min:v=>Math.max(0,Math.floor(v.min-2)),max:100,axisLabel:{color:'#7e8a9f',formatter:'{value}%'},splitLine:{lineStyle:{color:'#283143'}}},{type:'value',axisLabel:{color:'#657188'},splitLine:{show:false}}],series:[{name:'稳定性',type:'line',connectNulls:false,smooth:.25,symbol:'circle',symbolSize:5,data:rows.map(r=>r.stability==null?null:+r.stability.toFixed(3)),lineStyle:{width:2,color:'#8177ff'},itemStyle:{color:'#8177ff'},areaStyle:{color:'rgba(129,119,255,.08)'}},{name:'请求量',type:'bar',yAxisIndex:1,data:rows.map(r=>r.requests),barMaxWidth:20,itemStyle:{color:'rgba(79,153,229,.28)',borderRadius:[3,3,0,0]}}]})}

function dayStrip(points){const rows=points||[];const dense=rows.length>60?' dense':'';const unit=bucketLabel(st.report?.meta?.timeline_bucket_sec||3600);return `<div class="day-strip${dense}">${rows.map(d=>{const cov=d.coverage||'missing';let c=cov==='missing'?'missing':cov==='provisional'?'provisional':cov==='legacy'?'legacy':'empty';let detail=cov==='missing'?'数据缺失':cov==='provisional'?'等待定稿':cov==='legacy'?'旧口径兼容数据':d.requests?nfmt(d.requests)+' 次 · '+pct(d.stability):'已确认无请求';if((cov==='complete_data'||cov==='complete_zero')&&d.requests)c=d.stability>=99?'good':d.stability>=95?'warn':'bad';return `<i class="${c}" title="${esc(dateTime(d.ts))} · ${esc(unit)} · ${esc(detail)}"></i>`}).join('')}</div>`}
function groupRow(g){
  const named=!!String(g.name||'').trim();
  const deltaValue=st.report?.meta?.comparison_available===true?g.delta_pp:null;
  const attributes=named?`role="button" tabindex="0" data-st-group="${esc(g.name)}"`:'style="cursor:default"';
  const title=named?`${st.expanded.has(g.name)?'▾':'▸'} ${esc(g.name)}`:'未归属分组';
  const description=named?`${esc(g.vendor||'未标记')} · ${nfmt(g.channels?.length||0)} 个实际渠道 · ${nfmt(g.model_count||g.models?.length||0)} 个模型`:'原记录未提供服务分组，保留计数';
  const share=named?`${(+g.share_pct||0).toFixed(1)}% 全站`:`另有 ${nfmt(g.rejected)} 次入口拒绝`;
  const action=named?`<button type="button" class="stability-open-detail" data-st-detail="group" data-group="${esc(g.name)}">完整详情 →</button>`:'<small>分组缺失，无法下钻</small>';
  return `<div class="stability-group-row" ${attributes}><span class="stability-title"><i class="${health(g)}"></i><span><b>${title}</b><small>${description}</small></span></span><span class="stability-rate"><b>${pct(g.stability)}</b><small class="${deltaClass(deltaValue)}">${delta(deltaValue)}</small></span>${dayStrip(g.timeline)}<span class="stability-cell-num"><b>${nfmt(g.requests)}</b><small>${share}</small></span><span class="stability-cell-num"><b>${nfmt(g.problems)}</b><small>${pct(g.problem_rate)}</small></span><span>${action}</span></div>`;
}
function channelRow(g,ch){const state=ch.current===false?'历史渠道':ch.status===1?'当前启用':ch.status?'当前停用':'状态未知',deltaValue=st.report?.meta?.comparison_available===true?ch.delta_pp:null;return `<div class="stability-channel-row"><span class="stability-title"><i class="${health(ch)}"></i><span><b>#${ch.id} ${esc(ch.name)}</b><small>${esc(ch.vendor||'未标记')} · ${state} · ${nfmt(ch.model_count||ch.models?.length||0)} 个模型</small></span></span><span class="stability-rate"><b>${pct(ch.stability)}</b><small class="${deltaClass(deltaValue)}">${delta(deltaValue)}</small></span>${dayStrip(ch.timeline)}<span class="stability-cell-num"><b>${nfmt(ch.requests)}</b><small>${(+ch.share_pct||0).toFixed(1)}% 分组</small></span><span class="stability-cell-num"><b>${nfmt(ch.problems)}</b><small>${pct(ch.problem_rate)} · 贡献 ${(+ch.problem_share_pct||0).toFixed(1)}%</small></span><span><button type="button" class="stability-open-detail" data-st-detail="channel" data-group="${esc(g.name)}" data-channel="${ch.id}">完整详情 →</button></span></div>`}
function renderGroups(){const el=$('stGroupList');if(!el)return;const groups=st.report?.groups||[];el.innerHTML=groups.map(g=>{let detail='';if(st.expanded.has(g.name)){detail=st.detailLoading.has(g.name)?'<div class="stability-loading"><i class="stability-spinner"></i><span>正在加载该分组详情…</span></div>':g._detail_loaded?(g.channels||[]).map(ch=>channelRow(g,ch)).join('')+(g.rejected?`<div class="stability-channel-row"><span class="stability-title"><i class="wait"></i><span><b>未归属请求（明确记录）</b><small>选择渠道前结束，不属于任何真实渠道；当前仅保留计数</small></span></span><span class="stability-rate"><b>—</b><small>不计算稳定性</small></span><span></span><span class="stability-cell-num"><b>${nfmt(g.rejected)}</b><small>明确记录</small></span><span class="stability-cell-num"><b>—</b><small>不参与问题数</small></span><span></span></div>`:''):'<div class="stability-empty"><p>详情尚未加载</p></div>'}return groupRow(g)+detail}).join('')||'<div class="stability-empty"><b>当前筛选没有有流量分组</b></div>'}
async function ensureGroupDetail(name){if(!String(name||'').trim())return null;const current=(st.report?.groups||[]).find(g=>g.name===name);if(!current||current._detail_loaded)return current;if(st.detailPromises.has(name))return st.detailPromises.get(name);const generation=st.generation,controller=new AbortController();st.detailControllers.set(name,controller);st.detailLoading.add(name);renderGroups();const promise=(async()=>{const res=await fetch('/stability/detail?'+queryParams({group:name}),{headers:{Accept:'application/json'},signal:controller.signal});if(res.status===401){location.href='/login';return null}const data=await res.json();if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);if(generation!==st.generation)return null;data.group.share_pct=current.share_pct;data.group._detail_loaded=true;const index=(st.report?.groups||[]).findIndex(g=>g.name===name);if(index>=0)st.report.groups[index]=data.group;return data.group})().finally(()=>{if(st.detailControllers.get(name)===controller)st.detailControllers.delete(name);if(st.detailPromises.get(name)===promise)st.detailPromises.delete(name);if(generation===st.generation){st.detailLoading.delete(name);renderGroups()}});st.detailPromises.set(name,promise);return promise}
async function groupClick(e){const detail=e.target.closest('[data-st-detail]');if(detail){e.preventDefault();e.stopPropagation();await openDrawer(detail.dataset.group,+detail.dataset.channel||0);return}const row=e.target.closest('[data-st-group]');if(!row)return;const name=row.dataset.stGroup;if(st.expanded.has(name)){st.expanded.delete(name);renderGroups();return}st.expanded.add(name);renderGroups();try{await ensureGroupDetail(name)}catch(error){if(error.name==='AbortError')return;st.expanded.delete(name);renderGroups();alert(error.message||'分组详情加载失败')}}

function rankRows(rows,problem){const max=Math.max(1,...rows.map(r=>problem?r.problems:r.requests));return rows.slice(0,8).map((r,i)=>`<div class="stability-rank-row"><i>${i+1}</i><b title="${esc((r.id?'#'+r.id+' ':'')+r.name)}">${esc((r.id?'#'+r.id+' ':'')+r.name)}</b><span class="rank-bar"><i style="width:${Math.max(2,(problem?r.problems:r.requests)/max*100)}%;${problem?'background:#e45b69':''}"></i></span><strong>${nfmt(problem?r.problems:r.requests)}</strong><small>${problem?pct(r.problem_rate):(+r.share_pct||0).toFixed(1)+'%'}</small></div>`).join('')||'<div class="stability-empty"><p>当前范围暂无数据</p></div>'}
function renderRankings(){const r=st.report?.rankings||{};$('stUsageRank').innerHTML=`<div class="stability-rank-label">服务分组</div>${rankRows(r.groups||[],false)}<div class="stability-rank-label">实际渠道</div>${rankRows(r.channels||[],false)}`;$('stProblemRank').innerHTML=rankRows([...(r.channels||[])].sort((a,b)=>b.problems-a.problems),true)}

function findEntity(groupName,channelID){const g=(st.report?.groups||[]).find(x=>x.name===groupName);if(!g)return null;if(channelID)return {kind:'channel',group:g,entity:(g.channels||[]).find(x=>x.id===channelID)};return {kind:'group',group:g,entity:g}}
async function openDrawer(groupName,channelID){if(!String(groupName||'').trim())return;try{await ensureGroupDetail(groupName)}catch(error){if(error.name==='AbortError')return;alert(error.message||'详情加载失败');return}const found=findEntity(groupName,channelID);if(!found?.entity)return;st.lastFocus=document.activeElement;st.drawer=found;st.drawerTab='run';$('stDrawerMask')?.classList.add('open');$('stDrawer')?.classList.add('open');$('stDrawer')?.setAttribute('aria-hidden','false');document.body.style.overflow='hidden';renderDrawer();$('stDrawerClose')?.focus()}
function closeDrawer(restoreFocus=true){if(st.drawerAbort){st.drawerAbort.abort();st.drawerAbort=null}st.drawer=null;$('stDrawerMask')?.classList.remove('open');$('stDrawer')?.classList.remove('open');$('stDrawer')?.setAttribute('aria-hidden','true');document.body.style.overflow='';if(st.drawerChart){st.drawerChart.dispose();st.drawerChart=null}if(restoreFocus&&st.lastFocus?.focus)st.lastFocus.focus();st.lastFocus=null}
function renderDrawer(){if(!st.drawer)return;const x=st.drawer.entity;const title=st.drawer.kind==='channel'?`#${x.id} ${x.name}`:x.name;$('stDrawerTitle').textContent=title;$('stDrawerSubtitle').textContent=`${st.drawer.kind==='channel'?'上游渠道 · '+st.drawer.group.name:'服务分组'} · ${st.report.meta.from} 至 ${st.report.meta.to}`;document.querySelectorAll('[data-st-drawer-tab]').forEach(b=>{b.classList.toggle('active',b.dataset.stDrawerTab===st.drawerTab);b.hidden=b.dataset.stDrawerTab==='timeline'});const body=$('stDrawerBody');if(st.drawerTab==='problems'){renderDrawerProblems();return}const nav={days:st.days,group:st.drawer.group.name};if(st.custom){nav.from=st.custom.from;nav.to=st.custom.to;delete nav.days}if(st.drawer.kind==='channel')nav.channel=x.id;const finance=st.drawer.kind==='channel'?`<div class="monitor-cross-actions"><button type="button" onclick="monitorOpenEncoded('channels','${encodeNav(nav)}')">查看使用与倍率配置 →</button></div>`:'';body.innerHTML=`${finance}<section class="stability-drawer-kpis"><div><small>历史日志推断稳定性</small><b>${pct(x.stability)}</b></div><div><small>历史日志请求</small><b>${nfmt(x.requests)}</b></div><div><small>问题请求</small><b>${nfmt(x.problems)}</b></div><div><small>环比变化</small><b class="${deltaClass(x.delta_pp)}">${x.delta_pp==null?'—':(x.delta_pp>=0?'+':'')+x.delta_pp.toFixed(2)+' pp'}</b></div></section><section class="stability-panel-head" style="border:1px solid rgb(var(--crb-30394b));border-bottom:0;border-radius:10px 10px 0 0"><div><h3>每日稳定性曲线</h3><p>仅还原当前所选对象的历史日志推断</p></div></section><div id="stDrawerChart" class="stability-chart"></div><section class="stability-model-list"><div class="stability-panel-head"><div><h3>${st.drawer.kind==='group'?'模型表现':'承载模型'}</h3><p>按历史日志请求量排序</p></div></div>${(x.models||[]).map(m=>`<div class="stability-model-row"><b>${esc(m.name)}</b><span>${pct(m.stability)}</span><small>${nfmt(m.requests)} 请求</small><small>${nfmt(m.problems)} 问题</small></div>`).join('')||'<div class="stability-empty"><p>当前范围无模型数据</p></div>'}</section>`;renderDrawerChart(x.daily||[])}

function renderDrawerChart(days){const el=$('stDrawerChart');if(!el||!window.echarts)return;if(st.drawerChart)st.drawerChart.dispose();st.drawerChart=echarts.init(el);st.drawerChart.setOption({animation:false,grid:{left:48,right:22,top:26,bottom:35},tooltip:{trigger:'axis'},xAxis:{type:'category',data:days.map(d=>d.date.slice(5)),axisLabel:{color:'#778399'},axisLine:{lineStyle:{color:'#354055'}}},yAxis:{type:'value',min:v=>Math.max(0,Math.floor(v.min-2)),max:100,axisLabel:{color:'#778399',formatter:'{value}%'},splitLine:{lineStyle:{color:'#283143'}}},series:[{type:'line',smooth:.25,connectNulls:false,data:days.map(d=>d.stability),lineStyle:{color:'#8177ff',width:2},itemStyle:{color:'#8177ff'},areaStyle:{color:'rgba(129,119,255,.08)'}}]})}
async function renderDrawerProblems(){const body=$('stDrawerBody');if(!st.drawer)return;if(st.drawerAbort)st.drawerAbort.abort();st.drawerAbort=new AbortController();const current=st.drawer;loading(body,'正在读取该对象的原始错误分布…');const extra={group:current.group.name};if(current.kind==='channel')extra.channel=current.entity.id;try{const res=await fetch('/stability/problems?'+queryParams(extra),{headers:{Accept:'application/json'},signal:st.drawerAbort.signal});const d=await res.json();if(!res.ok)throw new Error(d.error||`HTTP ${res.status}`);if(st.drawer===current)body.innerHTML=problemTable(d,true)}catch(e){if(e.name!=='AbortError'&&st.drawer===current)errorBox(body,e.message)}}

async function loadProblems(){
  if(st.view!=='problems')return;
  if(st.problemAbort)st.problemAbort.abort();
  const controller=new AbortController();
  st.problemAbort=controller;
  const key=queryParams().toString();
  // 低于 95% 的入口复用同范围主报表 health，避免前端复制阈值。若报表正在加载，
  // 直接等待同一个 promise；没有同范围报表时与问题请求并行发起一次正常报表请求。
  const reportWait=st.reportKey===key?Promise.resolve():
    (st.reportPromise&&st.reportPromiseKey===key?st.reportPromise:loadReport());
  loading($('stProblemBody'),'正在汇总问题与证据…');
  try{
    const res=await fetch('/stability/problems?'+key,{headers:{Accept:'application/json'},signal:controller.signal});
    if(res.status===401){location.href='/login';return}
    const data=await res.json();
    if(!res.ok)throw new Error(data.error||`HTTP ${res.status}`);
    await reportWait;
    // 问题响应可能先返回、随后等待同范围主报表。等待期间若用户改了范围，旧请求
    // 即使 fetch 已结束也必须失去写 DOM 的资格。
    if(st.problemAbort!==controller||controller.signal.aborted||queryParams().toString()!==key)return;
    $('stProblemBody').innerHTML=problemTable(data,false);
  }catch(e){if(e.name!=='AbortError'&&st.problemAbort===controller)errorBox($('stProblemBody'),e.message)}
}
const cstHHMM=ts=>{const p=new Intl.DateTimeFormat('en-GB',{timeZone:'Asia/Shanghai',hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).formatToParts(new Date(ts*1000));const v=t=>p.find(x=>x.type===t)?.value||'00';return `${v('hour')}:${v('minute')}`};
function problemDiagnosisContext(d,p,channelID,ch){
  const from=+d.from_ts||0,to=+d.to_ts||0,valid=from>0&&to>from;
  // monitorNavigate 只把一级标量写入 URL hash；不能传嵌套对象，否则会变成
  // "[object Object]"。用带前缀的扁平字段明确标识它们属于稳定性原范围。
  const base={
    preset:'channel_diagnosis',channel_id:channelID,scope:'err_anom',
    stability_from_ts:from,stability_to_ts:to,
    stability_requests:+ch?.requests||0,stability_problems:+ch?.problems||0,
    stability_anomaly:+ch?.anomaly||0,stability_failed:+ch?.failed||0,
    stability_rate:ch?.stability==null?'':+ch.stability
  };
  const sameDay=valid&&cstDate(from)===cstDate(to-1);
  if(sameDay)return {...base,date:cstDate(from),from_time:cstHHMM(from),to_time:cstHHMM(to-1)};
  let last=+p.last_ts||0;
  if(valid)last=Math.min(Math.max(last||from,from),to-1);
  return {...base,date:cstDate(last||Math.floor(Date.now()/1000)),from_time:'00:00',to_time:'23:59'};
}
function problemChannelState(channelID,compactMode){
  if(compactMode&&st.drawer){
    if(st.drawer.kind==='channel'&&+st.drawer.entity?.id===+channelID)return st.drawer.entity;
    const channel=(st.drawer.group?.channels||[]).find(ch=>+ch.id===+channelID);
    return channel||null;
  }
  // 主问题表只能使用同一 query key 的报表；加载失败时宁可显示“待核验”，
  // 也不能拿上一时间范围的 health 误开“低于 95%”入口。
  if(st.reportKey!==queryParams().toString())return null;
  return (st.report?.rankings?.channels||[]).find(ch=>+ch.id===+channelID)||null;
}
function problemChannelActions(d,p,compactMode){
  const ids=[...new Set((p.channel_ids||[]).map(Number).filter(id=>Number.isInteger(id)&&id>0))];
  if(!ids.length)return '<small>未归属渠道</small>';
  return `<div class="stability-problem-channels">${ids.map(id=>{
    const ch=problemChannelState(id,compactMode),name=ch?.name?` ${esc(ch.name)}`:'';
    if(ch?.health==='bad')return `<button type="button" class="stability-problem-diagnose" onclick="monitorOpenEncoded('logchain','${encodeNav(problemDiagnosisContext(d,p,id,ch))}')"><b>#${id}${name}</b> 查看不稳定原因</button>`;
    const state=ch?.health==='nosample'?'样本不足':ch?.stability==null?'稳定性待核验':`${pct(ch.stability)} · ${ch.health==='warn'?'关注':'正常'}`;
    return `<span class="stability-problem-channel" title="当前范围未达到低于 95% 的不稳定入口条件"><b>#${id}${name}</b><small>${esc(state)}</small></span>`;
  }).join('')}</div>`;
}
function problemTable(d,compactMode){const rows=d.problems||[];let coverage='';if(+d.pending_minutes>0)coverage+=`<div class="alert">历史日志错误采集仍有 ${nfmt(d.pending_minutes)} 个分钟待处理；下列排行只包含已完整采集的分钟，不会把部分数据当成完整结果。</div>`;if(+d.uncovered_minutes>0)coverage+=`<div class="alert">当前日期范围有 ${nfmt(d.uncovered_minutes)} 个分钟尚无历史日志错误覆盖；不能据此判断未覆盖时段没有错误。</div>`;if(!rows.length)return `${coverage}<div class="stability-empty"><b>当前范围没有已采集的历史日志问题</b><p>这不表示用户侧或未覆盖时段一定没有问题。</p></div>`;return `${coverage}${!compactMode?`<div class="stability-advice-pending"><b>口径边界：</b>以下只统计已经进入服务链路并形成脱敏问题签名的请求；未归属请求只在分组详情保留计数。</div>`:''}<div class="stability-problem-list"><div class="stability-problem-head"><span>来源 / error code</span><span>脱敏问题签名</span><span>影响范围</span><span style="text-align:right">数量</span><span>最后出现</span></div>${rows.map(p=>`<div class="stability-problem-row"><span><b class="code">${esc(p.code||'无明确 code')}</b><small>${esc(p.source)}</small></span><code>${esc(p.message||'(空)')}${p.truncated?' …（已截断）':''}</code><span><small>${esc((p.groups||[]).slice(0,3).join('、')||'—')}</small>${problemChannelActions(d,p,compactMode)}</span><span class="count">${nfmt(p.count)}</span><small>${dateTime(p.last_ts)}</small></div>`).join('')}</div>${d.truncated?'<div class="alert">问题类型超过接口安全上限，仅显示数量最高的部分。</div>':''}`}

document.addEventListener('DOMContentLoaded',()=>{if($('tab-stability')&&!st.inited)init()});
})();
