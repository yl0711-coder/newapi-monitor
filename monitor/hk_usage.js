// 香港站用量：与主站分开取数、分开显示，绝不合计。
(function(){
'use strict';
const view=document.getElementById('usageViewHK'),bar=document.getElementById('siteSwitch');
// 站点选择：只有已接入香港数据的页面显示切换；其余页面始终是主站。
const PAGES={usage:'香港站每日消费，以及分组、模型、渠道用量','usage-logs':'香港站消费和退款记录 · 每 5 分钟同步 · 暂未采集报错和耗时'};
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
const userText=(d,id)=>(d.users||{})[id]||member(id)?.username||`用户 #${id}`,userName=(d,id)=>E(userText(d,id));
// 香港站名单：与主站名单分开保存，两站的用户编号互不相干。
let list=[],listState='',find='',report=null,group=null,allGroups=false; // group：null=全部，0=未分组，>0=分组编号
const groupOf=id=>+member(id)?.group_id||0;
const member=id=>list.find(u=>u.user_id===id);
const companyTag=id=>{
  if(listState!=='ok')return'';
  const u=member(id);
  if(u?.group_name)return ` <span class="gtag">${E(u.group_name)}</span>`;
  return ' <span class="muted" style="font-size:12px">未分组</span>'+(IS_ROOT&&!u?` <a href="javascript:void 0" class="g-link" style="font-size:12px" data-hk-join="${id}" title="加入香港站用户名单；主站有同名用户时，自动归到同一分组">设置分组</a>`:'');
};
// 按公司汇总只统计香港站；没归到公司的用户单列，保证与总数一致。
function companies(d){
  const out=new Map(),sum=['requests','prompt_tokens','completion_tokens','cache_read_tokens','cost_usd'];
  for(const c of d.cells){
    const key=member(c.user_id)?.group_name||'未分组';
    const r=out.get(key)||{key,...Object.fromEntries(sum.map(k=>[k,0]))};
    for(const k of sum)r[k]+=+c[k]||0;
    out.set(key,r);
  }
  return [...out.values()].sort((a,b)=>b.cost_usd-a.cost_usd);
}
function groupSpend(){
  if(!report||user||listState!=='ok')return null;
  const m={};
  for(const c of report.cells){const g=groupOf(c.user_id);m[g]=(m[g]||0)+(+c.cost_usd||0)}
  return m;
}
// 分组两站共用：香港站同样列出全部分组，人数和消费只算香港站。
function groupCards(d){
  const spend=groupSpend()||{},people=new Map(),ids=new Set(list.map(u=>u.user_id));
  for(const c of d.cells)ids.add(c.user_id);
  for(const id of ids){const g=groupOf(id);people.set(g,(people.get(g)||0)+1)}
  const n=g=>people.get(g)||0,cost=g=>spend[g]||0;
  let rows=usageGroups.map(g=>({id:g.id,name:g.name})).sort((a,b)=>cost(b.id)-cost(a.id)||n(b.id)-n(a.id)||a.name.localeCompare(b.name,'zh-CN'));
  if(n(0))rows.splice(rows.filter(g=>n(g.id)).length,0,{id:0,name:'未分组'}); // 排在有用户的分组之后
  const max=Math.max(1,(usageRowCap||5)-2),total=rows.length;
  if(!allGroups&&total>max){const head=rows.slice(0,max),cur=group===null||head.some(g=>g.id===group)?null:rows.find(g=>g.id===group);rows=cur?[...head,cur]:head}
  const main=new Map(usageGroups.map(g=>[g.id,+g.members||0]));
  const card=(id,ico,name,count,money)=>`<div class="grpcard${id===''?' g-all':''}${String(group??'')===String(id)?' active':''}" data-hk-group="${id}"><div class="g-top"><span class="g-ico">${ico}</span><span class="g-nm" title="${E(name)}">${E(name)}</span></div><div class="g-sub">${count?`${count} 人`:'香港站暂无用户'}${main.get(id)?`（主站另有 ${main.get(id)}）`:''}</div><div class="g-sub">范围消费 <b>${fmtCost(money)}</b></div></div>`;
  return card('','👥','全部用户',ids.size,d.summary.cost_usd)+rows.map(g=>card(g.id,g.id?'🏢':'📂',g.name,n(g.id),cost(g.id))).join('')
    +(rows.length<total?`<div class="grpcard grpmore" data-hk-groups="1"><div class="m-h">+${total-rows.length} 更多</div><div class="m-s">展开全部分组 ▾</div></div>`:allGroups&&total>max?'<div class="grpcard grpmore" data-hk-groups=""><div class="m-h">收起</div><div class="m-s">只看前几个 ▴</div></div>':'');
}
function paintGroups(){
  const box=document.getElementById('hkGroups');if(!box||!report)return;
  box.innerHTML=groupCards(report);
  requestAnimationFrame(()=>{ // 折叠时只占一行
    const first=box.querySelector('.grpcard');if(!first?.offsetWidth)return;
    const cap=Math.max(1,Math.floor((box.clientWidth+10)/(first.offsetWidth+10)));
    if(cap!==usageRowCap){usageRowCap=cap;paintGroups()}
  });
}
function matrix(d){
  const users=new Map(),cell=new Map(),day={};let max=0;
  for(const c of d.cells){
    users.set(c.user_id,(users.get(c.user_id)||0)+c.cost_usd);cell.set(c.user_id+'|'+c.date,c);
    day[c.date]=(day[c.date]||0)+c.cost_usd;max=Math.max(max,c.cost_usd);
  }
  // 名单里的用户没有用量也列出来，不然看起来像没添加成功。
  for(const u of list)if((!user||u.user_id===user)&&!users.has(u.user_id))users.set(u.user_id,0);
  if(!users.size)return '<div class="muted" style="text-align:center;padding:22px">所选日期内香港站没有用量</div>';
  if(users.size*d.days.length>20000)return '<div class="muted" style="text-align:center;padding:22px">用户和天数较多，请缩短日期范围</div>';
  const q=find.trim().toLowerCase(),shown=[...users].filter(([id])=>{const u=member(id);if(!user&&group!==null&&groupOf(id)!==group)return false;return !q||[userText(d,id),u?.group_name,String(id)].some(x=>String(x||'').toLowerCase().includes(q))});
  if(!shown.length)return '<div class="muted" style="text-align:center;padding:22px">没有匹配的用户</div>';
  const part=!user&&(!!q||group!==null),keep=new Set(shown.map(([id])=>id));
  const sum=x=>d.cells.reduce((s,c)=>keep.has(c.user_id)&&(!x||c.date===x)?s+c.cost_usd:s,0);
  const heat=v=>v>0&&max>0?` style="background:rgba(245,158,11,${(0.08+0.30*Math.sqrt(v/max)).toFixed(3)})"`:'';
  const rows=shown.sort((a,b)=>b[1]-a[1]||userText(d,a[0]).localeCompare(userText(d,b[0]),'zh-CN')).map(([id,total])=>`<tr><td><a href="javascript:void 0" data-hk-user="${id}" style="color:var(--accent);text-decoration:none" title="香港站用户编号 ${id}">${userName(d,id)}</a>${companyTag(id)}</td><td class="right num"><b>${fmtCost(total)}</b></td>`
    +d.days.map(x=>{const c=cell.get(id+'|'+x);return c?`<td class="right num"${heat(c.cost_usd)} title="${E(x)} · ${N(c.requests)} 次请求 · ${N(c.tokens)} Tokens">${fmtCost(c.cost_usd)}</td>`:'<td class="right num"><span class="muted">—</span></td>'}).join('')+'</tr>').join('');
  return `<div class="monitor-table-scroll"><table style="white-space:nowrap"><thead><tr><th>用户</th><th class="right">范围消费</th>${d.days.map(x=>`<th class="right" title="${E(x)}">${E(x.slice(5))}</th>`).join('')}</tr></thead><tbody>${rows}`
    +`<tr class="mxfoot"><td><b>${part?'筛选合计':'合计'}</b></td><td class="right num"><b>${fmtCost(part?sum():d.summary.cost_usd)}</b></td>${d.days.map(x=>`<td class="right num"><b>${x in day?fmtCost(part?sum(x):day[x]):'<span class="muted">—</span>'}</b></td>`).join('')}</tr></tbody></table></div>`;
}
function dims(title,rows){
  const body=rows.length?rows.map(r=>`<tr><td>${E(r.key||'—')}</td><td class="right num">${N(r.requests)}</td><td class="right num">${N(r.prompt_tokens)}</td><td class="right num">${N(r.completion_tokens)}</td><td class="right num">${N(r.cache_read_tokens)}</td><td class="right num">${fmtCost(r.cost_usd)}</td></tr>`).join(''):'<tr><td colspan="6" class="muted" style="text-align:center;padding:18px">范围内无数据</td></tr>';
  return `<div class="card"><div class="card-header">${title}</div><div class="monitor-table-scroll monitor-table-medium"><table><thead><tr><th>名称</th><th class="right">请求</th><th class="right">输入 Tokens</th><th class="right">输出 Tokens</th><th class="right">缓存读取</th><th class="right">消费</th></tr></thead><tbody>${body}</tbody></table></div></div>`;
}
function render(d){
  report=d;
  const s=d.summary,warn=d.sync.level!=='ok';
  document.getElementById('usageRangeNote').textContent=`统计范围 ${d.from} ~ ${d.to}(CST)`;
  view.innerHTML=`<div class="toolbar"><b style="font-size:15px">${user?`香港站 · ${userName(d,user)}`:'香港站'}</b>${user?'<button type="button" class="btn" data-hk-back>← 返回全部用户</button><button type="button" class="btn" data-hk-logs>查看使用日志</button>':''}`
    +`<span class="muted" style="font-size:13px"${warn?' role="status"':''}>${warn?`<span style="color:rgb(var(--cr-fbbf24))">${E(d.sync.message)}</span> · `:''}最近同步 ${at(d.sync.last_success_at)} · 最新记录 ${at(d.sync.newest_record_at)}</span>${user?'':`<input type="text" id="hkUserFind" class="uinput" aria-label="搜索香港站用户" placeholder="搜索用户名 / 公司 / 用户ID" value="${E(find)}" style="margin-left:auto;width:220px">`}</div>`
    +`<div class="usage-summary">${item('香港站范围消费',fmtCost(s.cost_usd),'amber')}<span class="us-sep"></span>${item('请求',N(s.requests))}<span class="us-sep"></span>${item('输入 Tokens',N(s.prompt_tokens))}${item('输出 Tokens',N(s.completion_tokens))}${item('缓存读取',N(s.cache_read_tokens))}${s.refund_records?`<span class="us-sep"></span>${item('退款',fmtCost(s.refund_usd))}`:''}</div>`
    +(user||listState!=='ok'?'':'<div class="card"><div class="card-header">🏢 客户分组 <span class="muted" style="font-weight:400;font-size:12px">· 分组两站共用，这里只算香港站的用户和消费 · 点卡片=只看该公司，再点取消</span></div><div id="hkGroups" class="grpcards"></div></div>')
    +`<div class="card" id="hkMatrixCard"><div class="card-header">💰 香港站每日消费 <span class="muted" style="font-weight:400;font-size:12px">· 美元，按东八区自然日${user?'':' · 点用户看详情'}</span></div><div id="hkMatrix">${matrix(d)}</div></div>`
    +(user||listState!=='ok'?'':dims('香港站 · 按公司',companies(d)))+dims('香港站 · 按分组',d.by_group)+dims('香港站 · 按模型',d.by_model)+dims('香港站 · 按渠道',d.by_channel)
    +(d.channel_tests?`<div class="muted" style="padding:4px 2px;font-size:12px">范围内另有 ${N(d.channel_tests)} 条渠道测试记录，不计入用量，与主站口径一致。</div>`:'');
  paintGroups();renderGroupsManage();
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
  on=hk;user=0;seq++;report=null;find='';group=null;
  const card=document.getElementById('usrMgmtCard'),admin=document.getElementById('usageHKAdmin'),pick=document.getElementById('usrSite');
  // 同一套分组和名单卡片，两个站点的页面共用；在哪个站点打开就默认加到哪个站点。
  document.getElementById(hk?'usageHKAdmin':'usageViewList').append(document.getElementById('grpMgmtCard'),card);admin.hidden=!hk;
  if(pick){pick.value=hk?'hk':'main';pickSite()}
  // 待跟进按公司看、两站一起判断，两个站点的页面都显示同一张。
  const top=document.getElementById('usageHKTop'),follow=document.getElementById('followCard');top.hidden=!hk;
  if(hk)top.append(follow);else document.getElementById('usageSummary').after(follow);
  usrMgmtPage=1;renderUsageUsers();renderGroupsManage();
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
function openUser(id){
  if(!on)window.monitorNavigate('usage',{site:'hk'});
  usageRange='30d';usageApplyPreset();
  user=id;load();view.scrollIntoView({block:'start'});
}
async function loadStatus(){
  const el=document.getElementById('syncHKUsage');if(!el)return;
  try{
    const d=await syncFetchJSON('/usage/sites/hk/status');
    el.innerHTML=syncKV('状态',d.message)+syncKV('最近成功同步',at(d.last_success_at))+syncKV('最新一条记录',at(d.newest_record_at))+syncKV('渠道信息更新时间',at(d.channels_at))+syncKV('用户名更新时间',at(d.names_at))+syncKV('待重试批次',N(d.pending_failures))+syncKV('不计入汇总的内部记录',N(d.excluded));
    el.classList.toggle('warn',d.level!=='ok');
  }catch(e){el.innerHTML='<div>香港站同步状态暂时无法读取</div>'}
}
bar.addEventListener('click',e=>{const b=e.target.closest('[data-site]');if(b)choose(b.dataset.site)});
view.addEventListener('click',e=>{
  const join=e.target.closest('[data-hk-join]');
  if(join){joinUser(join.dataset.hkJoin);return}
  const more=e.target.closest('[data-hk-groups]');
  if(more){allGroups=!!more.dataset.hkGroups;paintGroups();return}
  const g=e.target.closest('[data-hk-group]');
  if(g){
    const id=g.dataset.hkGroup===''?null:+g.dataset.hkGroup;group=group===id?null:id;
    paintGroups();document.getElementById('hkMatrix').innerHTML=matrix(report);
    if(group!==null)document.getElementById('hkMatrixCard').scrollIntoView({behavior:'smooth',block:'start'});
    return;
  }
  if(e.target.closest('[data-hk-logs]')){window.monitorNavigate('usage-logs',{site:'hk',username:userText(report,user),...rangeTimes()});return}
  const u=e.target.closest('[data-hk-user]');
  if(u){user=+u.dataset.hkUser;load()}else if(e.target.closest('[data-hk-back]')){user=0;load()}
});
view.addEventListener('input',e=>{
  if(e.target.id!=='hkUserFind'||!report)return;
  find=e.target.value;document.getElementById('hkMatrix').innerHTML=matrix(report);
});
const rangeTimes=()=>({startTime:Date.parse(report.from+'T00:00:00+08:00'),endTime:Date.parse(report.to+'T23:59:59+08:00')});
const say=text=>{const el=document.getElementById('usrMsg');if(el)el.textContent=text};
function pickSite(){
  const hk=document.getElementById('usrSite')?.value==='hk',input=document.getElementById('usrInput');
  if(input)input.placeholder=hk?'香港站用户ID / 用户名':'用户ID / 用户名 / 邮箱';
}
async function loadUsers(){
  try{
    const res=await fetch('/usage/sites/hk/users',{headers:{'Accept':'application/json'},cache:'no-store'});
    if(res.status===401){location.href='/login';return}
    if(!res.ok)throw new Error();
    list=((await res.json()).users||[]).map(u=>({...u,site:'hk'}));listState='ok';
    if(group&&!usageGroups.some(g=>g.id===group))group=null; // 选中的分组已删除
  }catch(e){listState='bad'} // 保留上一次读到的名单
  if(on&&report)render(report);
}
async function post(path,body){
  const res=await fetch('/usage/sites/hk/'+path,{method:'POST',headers:usagePostHeaders,body:JSON.stringify(body)});
  if(res.status===401){location.href='/login';throw new Error('请重新登录')}
  if(res.status===403)throw new Error('仅超级管理员可操作');
  const d=await res.json().catch(()=>({}));
  if(!res.ok||!d.ok)throw new Error(d.error||'操作失败 '+res.status);
  return d;
}
async function joinUser(id){
  try{
    const d=await post('users',{input:String(id),same_company:true});
    await usageLoadUsers();loadFollowUps();
    if(!d.user.group_id)alert(`已把「${d.user.username}」加入香港站名单。主站没有同名用户的分组可用，请在下面“用户管理”里选择分组。`);
  }catch(e){alert(e.message)}
}
async function addUser(input,gid){
  say('添加中…');
  try{
    const d=await post('users',{input:String(input),group_id:gid});
    say('已添加到香港站名单：'+d.user.username);
    const el=document.getElementById('usrInput');if(el)el.value='';
    await usageLoadUsers();loadFollowUps();
  }catch(e){say(e.message)}
}
async function change(path,id,body,question,el){
  if(question&&!confirm(question)){if(el)el.value=String(member(id)?.group_id||0);return}
  try{await post(path,{user_id:id,...body});say('');if(path==='users/note'){el.defaultValue=el.value;flashSaved(el);const u=member(id);if(u)u.note=el.value.trim();return}}
  catch(e){alert(e.message)}
  await usageLoadUsers();loadFollowUps();
}
function userRow(u){
  const same=u.main_user_id==null?'':u.main_user_id?`主站有同名用户 #${u.main_user_id}`:'只在香港站';
  return `<tr>${tag('hk')}<td class="num">#${u.user_id}</td><td>${E(u.username||'—')}${same?`<div class="muted" style="font-size:11px">${same}</div>`:''}</td><td class="muted">—</td>
    <td>${IS_ROOT?`<select class="uinput" aria-label="所属公司" style="padding:4px 8px;font-size:12px" onchange="MonitorHKUsage.setGroup(${u.user_id},this)">${groupOptions(u.group_id)}</select>`:E(u.group_name||'未分组')}</td>
    <td>${IS_ROOT?`<input class="uinput" aria-label="备注" maxlength="200" style="padding:4px 8px;font-size:12px;width:200px" value="${E(u.note||'')}" placeholder="备注(状态/联系人…)" onchange="MonitorHKUsage.setNote(${u.user_id},this)">`:E(u.note||'—')}</td>
    <td class="muted">${u.added_at?new Date(u.added_at*1000).toLocaleDateString():'—'}</td>
    <td class="right" style="white-space:nowrap">${IS_ROOT?`<a href="javascript:void 0" class="danger-link" onclick="MonitorHKUsage.remove(${u.user_id})">移除</a>`:''}</td></tr>`;
}
const tag=s=>`<td><span class="site-tag${s==='hk'?' hk':''}">${s==='hk'?'香港站':'主站'}</span></td>`;
const setGroup=(id,el)=>change('users/group',id,{group_id:+el.value},`把香港站用户「${member(id)?.username||'#'+id}」的公司改为「${el.selectedOptions[0].textContent}」？`,el);
const setNote=(id,el)=>change('users/note',id,{note:el.value},'',el);
const remove=id=>change('users/delete',id,{},`把香港站用户「${member(id)?.username||'#'+id}」移出名单？\n\n用量记录会保留。之后点“关联香港站同名用户”也不会自动加回，需要时可以手动添加。`);
const names=a=>a.slice(0,5).join('、')+(a.length>5?` 等 ${a.length} 个`:'');
function syncText(d){
  const r=d.result,out=[];
  if(r.added.length)out.push(`新加入 ${r.added.length} 个：${names(r.added)}`);
  if(r.company_filled.length)out.push(`补上公司 ${r.company_filled.length} 个：${names(r.company_filled)}`);
  if(!out.length)out.push('没有新的同名用户，刚在香港站注册的约 10 分钟后才能关联');
  if(r.company_differs.length)out.push(`公司与主站不同，未改动：${names(r.company_differs)}`);
  if(r.removed_by_hand.length)out.push(`之前手动移除，未加回：${names(r.removed_by_hand)}`);
  if(!d.latest)out.push('香港站最新用户名没有全部读到，本次按已有数据处理，可稍后再试');
  return `关联完成（香港站用户名截至 ${at(d.names_at)}）。`+out.join('；');
}
async function syncUsers(btn){
  btn.disabled=true;say('正在关联香港站同名用户…');
  try{const d=await post('users/sync',{});await usageLoadUsers();loadFollowUps();if(on)load();say(syncText(d))}
  catch(e){say(e.message)}
  finally{btn.disabled=false}
}
document.getElementById('hkUserSync')?.addEventListener('click',e=>syncUsers(e.currentTarget));
document.getElementById('usrSite')?.addEventListener('change',pickSite);
window.MonitorHKUsage={active:()=>on,groupSpend,openUser,apply:()=>show(site==='hk'),load,loadStatus,users:()=>list,userCount:()=>listState==='bad'?'名单读取失败':list.length+' 人',loadUsers,repaint:()=>{if(on&&report)render(report)},userRow,tag,addUser,setGroup,setNote,remove};
})();
