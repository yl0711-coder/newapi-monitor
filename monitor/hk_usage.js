// 香港站用量：与主站分开取数、分开显示，绝不合计。
(function(){
'use strict';
const view=document.getElementById('usageViewHK'),bar=document.getElementById('siteSwitch');
// 站点选择：只有已接入香港数据的页面显示切换；其余页面始终是主站。
const PAGES={usage:'香港站每日消费，以及分组、模型、渠道用量','usage-logs':'香港站消费和退款记录 · 每 5 分钟同步 · 暂未采集报错、耗时、用户名和令牌名'};
const KEY='monitor:site',hash=()=>new URLSearchParams(location.hash.slice(1));
let site='main',tab='';
try{if(sessionStorage.getItem(KEY)==='hk')site='hk'}catch(e){}
function enter(name){
  tab=name;
  if(!Object.hasOwn(PAGES,name))return;
  const q=hash(),asked=q.get('site');
  // 带筛选条件却没写站点的链接都来自主站页面，不能拿去查香港站。
  if(asked)site=asked==='hk'?'hk':'main';
  else if([...q.keys()].some(k=>k!=='tab'))site='main';
  try{sessionStorage.setItem(KEY,site)}catch(e){}
  if(site==='hk')q.set('site','hk');else q.delete('site');
  history.replaceState(null,'',location.pathname+location.search+'#'+q);
}
function paint(name){
  bar.hidden=!Object.hasOwn(PAGES,name);
  for(const b of bar.querySelectorAll('[data-site]'))b.setAttribute('aria-pressed',String(b.dataset.site===site));
  if(!bar.hidden&&site==='hk')document.getElementById('monitorPageSubtitle').textContent=PAGES[name];
}
function choose(next){
  if(next===site)return;
  const q=hash(),keep={site:next};
  for(const k of['startTime','endTime'])if(q.get(k))keep[k]=q.get(k);
  window.monitorNavigate(tab,keep);
}
window.MonitorSite={enter,paint,current:()=>site};
// 后退、前进或直接改地址不会重新加载页面；不跟着切换的话，地址写着香港站，显示的却是主站数据。
// 页面自己改地址用的是 replaceState，不会触发这里。
window.addEventListener('hashchange',()=>{
  const name=hash().get('tab');
  if(Object.hasOwn(PAGES,name))switchTab(name,true);
});
let on=false,seq=0,ctrl=null,user=0;
const E=v=>esc(String(v??'')),N=v=>fmtNum(v);
const at=ts=>+ts?new Date(ts*1000).toLocaleString('zh-CN',{hour12:false,timeZone:'Asia/Shanghai',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'}):'—';
const item=(label,value,cls)=>`<span class="us-item"><span class="us-l">${label}</span><span class="us-v ${cls||''}">${value}</span></span>`;
function matrix(d){
  const users=new Map(),cell=new Map(),day={};let max=0;
  for(const c of d.cells){
    users.set(c.user_id,(users.get(c.user_id)||0)+c.cost_usd);cell.set(c.user_id+'|'+c.date,c);
    day[c.date]=(day[c.date]||0)+c.cost_usd;max=Math.max(max,c.cost_usd);
  }
  if(!users.size)return '<div class="muted" style="text-align:center;padding:22px">所选日期内香港站没有用量</div>';
  if(users.size*d.days.length>20000)return '<div class="muted" style="text-align:center;padding:22px">用户和天数较多，请缩短日期范围</div>';
  const heat=v=>v>0&&max>0?` style="background:rgba(245,158,11,${(0.08+0.30*Math.sqrt(v/max)).toFixed(3)})"`:'';
  const rows=[...users].sort((a,b)=>b[1]-a[1]).map(([id,total])=>`<tr><td><a href="javascript:void 0" data-hk-user="${id}" style="color:var(--accent);text-decoration:none">香港站用户 #${id}</a></td><td class="right num"><b>${fmtCost(total)}</b></td>`
    +d.days.map(x=>{const c=cell.get(id+'|'+x);return c?`<td class="right num"${heat(c.cost_usd)} title="${E(x)} · ${N(c.requests)} 次请求 · ${N(c.tokens)} Tokens">${fmtCost(c.cost_usd)}</td>`:'<td class="right num"><span class="muted">—</span></td>'}).join('')+'</tr>').join('');
  return `<div class="monitor-table-scroll"><table style="white-space:nowrap"><thead><tr><th>用户</th><th class="right">范围消费</th>${d.days.map(x=>`<th class="right" title="${E(x)}">${E(x.slice(5))}</th>`).join('')}</tr></thead><tbody>${rows}`
    +`<tr class="mxfoot"><td><b>合计</b></td><td class="right num"><b>${fmtCost(d.summary.cost_usd)}</b></td>${d.days.map(x=>`<td class="right num"><b>${x in day?fmtCost(day[x]):'<span class="muted">—</span>'}</b></td>`).join('')}</tr></tbody></table></div>`;
}
function dims(title,rows){
  const body=rows.length?rows.map(r=>`<tr><td>${E(r.key||'—')}</td><td class="right num">${N(r.requests)}</td><td class="right num">${N(r.prompt_tokens)}</td><td class="right num">${N(r.completion_tokens)}</td><td class="right num">${N(r.cache_read_tokens)}</td><td class="right num">${fmtCost(r.cost_usd)}</td></tr>`).join(''):'<tr><td colspan="6" class="muted" style="text-align:center;padding:18px">范围内无数据</td></tr>';
  return `<div class="card"><div class="card-header">${title}</div><div class="monitor-table-scroll monitor-table-medium"><table><thead><tr><th>名称</th><th class="right">请求</th><th class="right">输入 Tokens</th><th class="right">输出 Tokens</th><th class="right">其中缓存读取</th><th class="right">消费</th></tr></thead><tbody>${body}</tbody></table></div></div>`;
}
function render(d){
  const s=d.summary,warn=d.sync.level!=='ok';
  document.getElementById('usageRangeNote').textContent=`统计范围 ${d.from} ~ ${d.to}(CST)`;
  view.innerHTML=`<div class="toolbar"><b style="font-size:15px">${user?`香港站用户 #${user}`:'香港站'}</b>${user?'<button type="button" class="btn" data-hk-back>← 返回全部用户</button>':''}`
    +`<span class="muted" style="font-size:13px"${warn?' role="status"':''}>${warn?`<span style="color:rgb(var(--cr-fbbf24))">${E(d.sync.message)}</span> · `:''}最近同步 ${at(d.sync.last_success_at)} · 最新记录 ${at(d.sync.newest_record_at)}</span></div>`
    +`<div class="usage-summary">${item('香港站范围消费',fmtCost(s.cost_usd),'amber')}<span class="us-sep"></span>${item('请求',N(s.requests))}<span class="us-sep"></span>${item('输入 Tokens',N(s.prompt_tokens))}${item('输出 Tokens',N(s.completion_tokens))}${item('其中缓存读取',N(s.cache_read_tokens))}${s.refund_records?`<span class="us-sep"></span>${item('退款',fmtCost(s.refund_usd))}`:''}</div>`
    +`<div class="card"><div class="card-header">💰 香港站每日消费 <span class="muted" style="font-weight:400;font-size:12px">· 美元，按东八区自然日${user?'':' · 点用户看详情'}</span></div>${matrix(d)}</div>`
    +dims('香港站 · 按分组',d.by_group)+dims('香港站 · 按模型',d.by_model)+dims('香港站 · 按渠道',d.by_channel)
    +(d.channel_tests?`<div class="muted" style="padding:4px 2px;font-size:12px">范围内另有 ${N(d.channel_tests)} 条渠道测试记录，不计入用量，与主站口径一致。</div>`:'');
}
async function load(){
  if(ctrl)ctrl.abort();
  ctrl=new AbortController();const mine=++seq,q=usageRangeParams(false);
  if(user)q.set('user_id',user);
  // Old figures must not stay under a newly chosen range.
  view.innerHTML='<div class="muted" style="padding:22px">正在读取香港站用量…</div>';
  document.getElementById('usageRangeNote').textContent='';
  try{
    const res=await fetch('/usage/sites/hk/report?'+q,{headers:{'Accept':'application/json'},cache:'no-store',signal:ctrl.signal});
    if(res.status===401){location.href='/login';return}
    const d=await res.json();
    if(mine!==seq||!on)return;
    if(!res.ok)throw new Error(d.error||'读取失败');
    render(d);
  }catch(e){if(e.name!=='AbortError'&&mine===seq&&on)view.innerHTML='<div class="alert">'+E(e.message)+'</div>'}
}
function show(hk){
  if(on===hk)return;
  on=hk;user=0;seq++;
  if(ctrl)ctrl.abort();
  // A main-site answer still in flight must not write into the Hong Kong view.
  usageBeginRequest();
  usageDetail=null;
  document.getElementById('usageErr').innerHTML='';
  document.getElementById('usageRangeNote').textContent='';
  view.hidden=!hk;view.innerHTML='';
  for(const id of ['usageSearch','usageAnalysisEntry'])document.getElementById(id).hidden=hk;
  if(hk){document.getElementById('usageViewList').hidden=true;document.getElementById('usageViewDetail').hidden=true}
  else usageShowView();
  usageRefresh();
}
async function loadStatus(){
  const el=document.getElementById('syncHKUsage');if(!el)return;
  try{
    const d=await syncFetchJSON('/usage/sites/hk/status');
    el.innerHTML=syncKV('状态',d.message)+syncKV('最近成功同步',at(d.last_success_at))+syncKV('最新一条记录',at(d.newest_record_at))+syncKV('渠道信息更新时间',at(d.channels_at))+syncKV('待重试批次',N(d.pending_failures))+syncKV('不计入汇总的内部记录',N(d.excluded));
    el.classList.toggle('warn',d.level!=='ok');
  }catch(e){el.innerHTML='<div>香港站同步状态暂时无法读取</div>'}
}
bar.addEventListener('click',e=>{const b=e.target.closest('[data-site]');if(b)choose(b.dataset.site)});
view.addEventListener('click',e=>{
  const u=e.target.closest('[data-hk-user]');
  if(u){user=+u.dataset.hkUser;load()}else if(e.target.closest('[data-hk-back]')){user=0;load()}
});
window.MonitorHKUsage={active:()=>on,apply:()=>show(site==='hk'),load,loadStatus};
})();
