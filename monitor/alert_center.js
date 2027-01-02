(()=>{
'use strict';
const {register,escape:h,el,stamp}=window.MonitorWB;
const kinds={errors:'客户排障',stability:'稳定性标红',spend:'消耗偏低',balance:'余额预警',pause:'建议暂停',token:'Token 异常'};
const zones=[['客户排障',['errors'],'troubleshoot','自动检查全部渠道和客户。次数取北京时间最近完整分钟，排名只看当天默认首屏前 100 行。'],['客户维护',['stability','spend','balance'],'maintenance','稳定性低于 90%、消耗偏低或余额低于典型全天消耗的 50% 时报警。月卡用户免余额预警。'],['分组治理',['pause'],'governance','自动检查全部分组。正式建议暂停时列出涉及分组与渠道，不会自动暂停。'],['Token 异常',['token'],'token','每笔当前有效的异常候选消费计一次。候选需复核，不代表已确认损失。']];
const states={ok:'已覆盖',partial:'部分覆盖，仍待核对',active:'已触发',recovered:'已解除',revised:'已修订',changed:'规则或名单变更',membership_changed:'名单变更',reminder_off:'已关闭持续提醒',pending:'待投递',leased:'已领取',sending:'发送中',accepted:'SMTP 已接受',suppressed:'已抑制',unknown:'结果未知，请人工复核',failed:'明确失败',recorded:'已记录',record_only:'仅站内',silent:'静默',disabled:'环境通知关闭',token_record_only:'仅记录，不重复发信',not_notified:'未投递过',cooldown:'冷却中',no_recovery:'不发恢复',queue_full:'队列满，待重新核验',token_daily:'Token 24 小时发送预算已用完，等待恢复',token_spacing:'Token 发送间隔未满 30 秒',facts_pending:'业务证据待重新核验',smtp_disabled:'共用报警或 SMTP 未就绪',receiver_disabled:'收件组不可用',history:'历史或修订记录不外发',legacy_owner:'原 Token 通道负责或归属待核对',already_owned:'本笔已有投递归属',restricted:'发送受限',waiting:'等待重新核验',before_send:'发送前失败',temporary_rejection:'临时拒绝',lost_ack:'未取得回执',rejected:'明确拒绝'};
const text=v=>states[v]||v||'待确认';
const button=(t,a,i='',primary=false)=>'<button type="button" data-ac="'+a+'" data-key="'+h(i)+'" class="'+(primary?'primary':'')+'">'+h(t)+'</button>';
const field=(name,title,v='',type='text')=>'<label>'+h(title)+'<input name="'+name+'" type="'+type+'" value="'+h(v)+'"></label>';
const select=(name,title,opts,val)=>'<label>'+h(title)+'<select name="'+name+'">'+Object.entries(opts).map(([k,v])=>'<option value="'+h(k)+'" '+(val===k?'selected':'')+'>'+h(v)+'</option>').join('')+'</select></label>';
const local=t=>t?new Date((t+28800)*1000).toISOString().slice(0,19):'';
const time=t=>t?Date.parse(t+'+08:00')/1000:0;
const dataFor=k=>data.zones.find(x=>x.zone===k);
let data,view='rules',filter='',last=[],rev=0,legacy=false,opener;
function shell(p){
 p.innerHTML='<h2>问题预警</h2><div class="ac-metrics" id="acTop"></div><div class="wb-row" id="acNav">'+button('业务规则','view','rules')+button('事件记录','view','events')+(data.root?'<a class="wb-link" href="/alert#center">通用与原有报警设置</a>':'')+'</div><p role="status" aria-live="polite"></p><div id="acContent"></div><section id="acHistory" hidden><div id="acControls"></div><div id="acEvents"></div><details id="acDelivery"><summary>最近投递</summary><div></div></details></section><dialog class="ac-sheet" id="acSheet" aria-labelledby="acTitle"></dialog>';
 el('acSheet').onclose=()=>opener?.focus();
 el('acDelivery').hidden=!data.root;
}
function toggle(name,label,value,note=''){
 return '<label class="ac-row"><span>'+label+'</span><input type="checkbox" role="switch" name="'+name+'" '+(value?'checked':'')+'><small>'+note+'</small></label>'
}
function number(name,label,value,low,high,unit,hint){
 return '<label class="ac-row"><span>'+label+'</span><input type="number" required step="1" min="'+low+'" max="'+high+'" name="'+name+'" value="'+h(value)+'"><small>'+unit+' · '+hint+'</small></label>'
}
function criteria(t){
 let html='';
 for(const [k,label,note,m,n] of [['byChannel','渠道','跨客户累计',5,5],['byCustomer','客户','跨渠道累计',10,3]]){
  html+='<div class="ac-block">'+toggle(k,'同一'+label+'出现同一错误',t[k].enabled,note)+number(k+'Minutes','该'+label+'最近多少分钟',t[k].minutes,1,60,'分钟','建议 '+m+' 分钟')+number(k+'Count','该'+label+'同一错误达到多少次',t[k].count,1,1000000,'次','建议 '+n+' 次，含第 '+n+' 次')+'</div>'
 }
 return html+'<div class="ac-block">'+toggle('firstPage','按影响面原因排名报警',t.firstPage.enabled,'仅客户排障默认首屏')+number('topK','主要原因进入前几名',t.firstPage.topK,1,5,'名','可填 1–5，建议前 3 名。仅 1 条也可能入榜')+'</div><p class="ac-summary"></p>'
}
function prior(z){
 if(!z.legacy?.length)return '';
 return '<aside><strong>现有规则仍在运行</strong><p>保存后由本区统一接管全部对象，停用下列旧规则和待发送记录，保留历史。原一天余额、指定对象、连续确认及 Token 仅站内等条件不自动沿用。</p>'+z.legacy.map(r=>'<p>'+h(r.Name)+' · 范围 '+h(r.Scope)+' · '+(r.Notify?'邮件':'仅站内')+' · 冷却 '+r.Cooldown+' 分钟</p>').join('')+'</aside>'
}
function formFor(z){
 const [title,,key,note]=zones.find(a=>a[2]===z.zone),c=z.config,m=c.mail;
 const more='<details><summary>更多设置</summary>'+number('aggregateSeconds','聚合等待',m.aggregateSeconds,0,3600,'秒','建议 0，0 不合并')+number('reminderMinutes','持续提醒间隔',m.reminderMinutes,0,43200,'分钟','建议 0，0 不持续提醒，非零应不小于冷却时间'+(key==='token'?'；仅提醒仍有效候选，每 24 小时最多 48 封，间隔至少 30 秒':''))+toggle('recovery','解除通知',m.recovery,'仅已成功通知的事件')+'<div class="wb-row">'+field('silentFrom','静默开始 · 北京时间',local(m.silentFrom),'datetime-local')+field('silentTo','静默结束 · 北京时间',local(m.silentTo),'datetime-local')+'</div><small>留空表示不静默。静默期间继续记录。</small></details>';
 return '<form class="ac-zone" id="ac-'+key+'" data-zone="'+key+'" novalidate><header><h3>'+title+'</h3><span class="tag"></span></header><p>'+note+'</p>'+prior(z)+'<fieldset '+(data.root?'':'disabled')+'>'+toggle('enabled','启用'+title+'报警',c.enabled,'本区独立评估')+(c.triggers?criteria(c.triggers):'')+'<div class="ac-block">'+number('cooldownMinutes','同一对象的同一问题多少分钟内不重发',m.cooldownMinutes,0,10080,'分钟','建议 30 分钟，0 关闭冷却')+toggle('mail','启用邮件通知',m.enabled,'关闭仍记录站内事件')+(data.root?'<label class="ac-row"><span>本区收件人</span><textarea name="recipients" rows="2" spellcheck="false" autocomplete="off" placeholder="输入邮箱地址">'+h((m.recipients||[]).join('\n'))+'</textarea><small>逗号或换行分隔，最多 20 个。不会使用全局名单。</small></label>':'')+'</div>'+more+'</fieldset><div class="ac-meta"></div><div class="wb-row">'+(data.root?button('试算','preview')+button('保存本区','save','',true)+button('发送测试邮件','test')+button('取消修改','reset'):'')+button('查看记录','records',key)+'</div><output aria-live="polite"></output></form>'
}
function summary(f){
 const e=f.elements,phrases=[];
 if(!e.byChannel)return;
 for(const [k,title] of [['byChannel','同一渠道'],['byCustomer','同一客户']]){
  if(e[k].checked)phrases.push(title+' '+(e[k+'Minutes'].value||'…')+' 分钟内同一错误 ≥ '+(e[k+'Count'].value||'…')+' 次')
 }
 if(e.firstPage.checked)phrases.push('进入默认首屏原因前 '+(e.topK.value||'…')+' 名');
 f.querySelector('.ac-summary').textContent=phrases.join('，或')||'启用排障时请至少选择一种触发方式'
}
function replaceZone(z){
 const id='ac-'+z.zone,old=el(id);
 if(old)old.outerHTML=formFor(z);else el('acContent').insertAdjacentHTML('beforeend',formFor(z));
 const f=el(id);
 f.saved=z.config;
 for(const input of f.querySelectorAll('input[type=datetime-local]'))input.step=1;
 summary(f);return f
}
function showZone(z){
 const f=el('ac-'+z.zone)||replaceZone(z),c=z.config;
 const changed=f.saved.version!==c.version||f.saved.confirmLegacy!==c.confirmLegacy;
 if(changed&&!f.dirty&&!f.busy&&!f.contains(document.activeElement))return showZoneWith(replaceZone(z),z);
 showZoneWith(f,z,changed)
}
function showZoneWith(f,z,changed){
 const c=z.config;
 f.querySelector('.tag').textContent=(c.enabled?'已启用':'未启用')+' · '+(c.version?'v'+c.version:'尚未保存');
 const all=(data.rules||[]).filter(r=>r.Zone===z.zone&&r.Enabled);
 const rows=all.map(r=>{
  const cur=data.cursors?.find(x=>x.Rule===r.ID&&x.Condition===r.Condition),n=data.activity?.find(x=>x.Rule===r.ID)?.N||0;
  return (data.root?r.Name:kinds[r.Kind])+' · '+(data.evaluate?text(cur?.Status):'评估关闭')+' · 活动 '+n+' · 最近评估 '+stamp(cur?.Attempt)+' · 数据截至 '+stamp(cur?.Through)
 });
 const now=Date.now()/1000;
 rows.push((z.reason||(now>=c.mail.silentFrom&&now<c.mail.silentTo?'静默中':'按规则投递'))+(z.lastDelivery?' · 最近投递 '+text(z.lastDelivery):'')+(data.root?(z.lastTest?' · 当前版本测试 '+text(z.lastTest):c.version?' · 当前版本尚未测试':''):''));
 if(changed)rows.push('设置已有更新，草稿已保留。请取消修改后重新核对。');
 f.querySelector('.ac-meta').textContent=rows.join('\n')
}
function invalid(input,reason){
 const panel=input.closest('details');if(panel)panel.open=true;
 input.setAttribute('aria-invalid','true');input.focus();throw Error(reason)
}
function draft(f){
 const e=f.elements,base=f.saved;
 for(const x of f.querySelectorAll('input[type=number]')){
  if(!/^\d+$/.test(x.value)||!x.validity.valid)invalid(x,x.closest('label').querySelector('span').textContent+' 请填写 '+x.min+'–'+x.max+' 的整数')
 }
 const recipients=[],seen=new Set();
 if(/\r|[\x00-\x09\x0b-\x1f]/.test(e.recipients.value))invalid(e.recipients,'收件人包含非法字符');
 for(const a of e.recipients.value.split(/[\n,，;；]/).map(s=>s.trim()).filter(Boolean)){
  if(!/^[^@\s<>:]+@[^@\s<>:]+$/.test(a)||a.length>254)invalid(e.recipients,'请逐项检查本区邮箱地址');
  if(!seen.has(a.toLowerCase())){seen.add(a.toLowerCase());recipients.push(a)}
 }
 if(recipients.length>20||e.mail.checked&&!recipients.length)invalid(e.recipients,'启用邮件须填写本区收件人，最多 20 个');
 const mail={enabled:e.mail.checked,recipients,cooldownMinutes:+e.cooldownMinutes.value,aggregateSeconds:+e.aggregateSeconds.value,reminderMinutes:+e.reminderMinutes.value,recovery:e.recovery.checked,silentFrom:time(e.silentFrom.value),silentTo:time(e.silentTo.value)};
 if(mail.reminderMinutes&&mail.reminderMinutes<mail.cooldownMinutes)invalid(e.reminderMinutes,'提醒间隔不能小于冷却时间');
 if(!e.silentFrom.validity.valid||!e.silentTo.validity.valid||Boolean(mail.silentTo)!==Boolean(mail.silentFrom)||mail.silentTo&&mail.silentTo<=mail.silentFrom)invalid(e.silentFrom,'请填写完整且先后有序的静默区间');
 const z={version:base.version,enabled:e.enabled.checked,mail,confirmLegacy:base.confirmLegacy};
 if(base.triggers){
  const count=k=>({enabled:e[k].checked,minutes:+e[k+'Minutes'].value,count:+e[k+'Count'].value});
  z.triggers={byChannel:count('byChannel'),byCustomer:count('byCustomer'),firstPage:{enabled:e.firstPage.checked,topK:+e.topK.value}};
  if(z.enabled&&!Object.values(z.triggers).some(v=>v.enabled))invalid(e.byChannel,'启用排障时请至少选择一种触发方式')
 }
 return z
}
function evidence(s){
 try{const v=JSON.parse(s);if(v.Label)return [v.Label,v.From?'起始 '+stamp(v.From):'',...(v.Lines||[])].filter(Boolean).join('\n')}catch{}
 return s||''
}
function preview(x){
 return [...x.conditions.map(c=>{
  const label=['ok','partial'].includes(c.status)?'已知命中 '+c.hits+'，未判 '+c.unknown:'覆盖不足，暂不可判断';
  return [c.name+' · '+text(c.status)+' · 截至 '+stamp(c.through)+' · '+label,...(c.sample||[]).map(v=>evidence(v.Evidence)),c.hits>50?'仅展示前 50 项':''].filter(Boolean).join('\n')
 }),x.reason||'符合发送条件时按本区策略投递','试算不生成事件，不发邮件。'].join('\n\n')
}
async function operate(f,a,{api,refresh}){
 if(f.busy)return;
 const k=f.dataset.zone,out=f.querySelector('output'),z=dataFor(k);
 if(a==='reset'){showZoneWith(replaceZone(z),z);return}
 try{
  const v=draft(f),label=zones.find(x=>x[2]===k)[0];
  if(a==='test'){
   if(!v.version||f.dirty||v.version!==z.config.version)throw Error('请先保存并核对本区设置');
   if(!f.saved.mail.recipients?.length)throw Error('请先保存本区收件人');
   if(!confirm(data.env+' · '+label+' · 发送测试邮件给已保存的收件人？\n'+f.saved.mail.recipients.join('\n')))return
  }
  if(a==='save'&&v.confirmLegacy&&!confirm('确认停用列出的旧规则和待发记录，改用当前全范围设置？'))return;
  f.busy=true;out.textContent='处理中…';
  f.querySelector('fieldset').disabled=true;
  const result=await api('zones/'+k+'/'+a,a==='test'?{version:v.version}:v);
  if(!f.isConnected)return;
  if(a==='save'){
   rev++;z.config=result;z.legacy=[];delete z.lastTest;
   const refocus=f.contains(document.activeElement)||document.activeElement===document.body;
   const next=replaceZone(z);showZoneWith(next,z);next.querySelector('output').textContent='已保存本区 v'+result.version;
   if(refocus)next.querySelector('[data-ac=save]').focus({preventScroll:true});refresh(true)
  }else{
   out.textContent=a==='preview'?preview(result):['已保存版本 v'+v.version,text(result.state),result.reason].filter(Boolean).join(' · ');
   if(a==='test')refresh(true)
  }
 }catch(err){out.textContent=err.message}
 finally{f.busy=false;f.querySelector('fieldset').disabled=false}
}
function controls(){
 el('acContent').hidden=view!=='rules';el('acHistory').hidden=view!=='events';
 el('acNav').querySelectorAll('button').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.key===view)));
 if(view!=='events')return;
 const q=new URLSearchParams(filter);
 el('acControls').innerHTML='<form id="acFilter">'+(legacy?'原报警尝试记录':select('zone','板块',{'':'全部',...Object.fromEntries(zones.map(a=>[a[2],a[0]]))},q.get('zone'))+select('kind','条件',{'':'全部',...kinds},q.get('kind'))+select('status','状态',{'':'全部',active:'已触发',recovered:'已解除',changed:'规则变更',revised:'已修订'},q.get('status'))+field('rule','规则编号',q.get('rule'))+(data.root?field('subject','对象',q.get('subject')):'')+field('delivery','通知结果代码',q.get('delivery'))+field('from','开始 · 北京',local(+q.get('from')).slice(0,16),'datetime-local')+field('to','截止 · 北京',local(+q.get('to')).slice(0,16),'datetime-local')+'<button>筛选</button>')+button('首页','first')+button('下一页','next')+(data.root?button(legacy?'返回业务事件':'原报警记录','legacy'):'')+'</form>';
 el('acEvents').source=null;el('acEvents').textContent='正在读取…'
}
function eventHTML(e){
 if(legacy)return '<p>'+stamp(e.Ts)+' · '+h(e.Kind)+' · 原报警尝试记录</p>';
 return '<button type="button" class="line" data-ac="detail" data-key="'+h(e.ID)+'">'+h(kinds[e.Kind])+' · '+h(e.Subject)+' · '+h(text(e.Status))+' · '+h(text(e.Delivery))+'<br>首次 '+stamp(e.First)+' / 最近 '+stamp(e.Latest)+' · 数据截至 '+stamp(e.Through)+' · '+e.Hits+' 次 · v'+e.Version+'<br>'+h(evidence(e.Evidence))+'</button>'
}
async function detail(k,api){
 const id=++rev;opener=document.activeElement;
 const x=await api('events/'+k),e=x.event,tab={errors:'logchain',balance:'customer-health',spend:'customer-health',stability:'customer-health',pause:'group-governance',token:'anomalies'}[e.Kind];
 if(id!==rev||!el('acSheet')||el('tab-alert-center').hidden)return;
 const d=el('acSheet');
 d.innerHTML='<h3 id="acTitle">'+h(kinds[e.Kind])+' · '+h(text(e.Status))+'</h3>'+button('关闭','close')+'<p>'+h(e.Subject)+' · '+h(evidence(e.Evidence))+'</p><p>规则 '+h(e.Rule)+' v'+e.Version+'</p>'+(x.changes||[]).map(t=>'<p>'+stamp(t.At)+' · '+h(text(t.Status))+' · '+h(evidence(t.Evidence))+'</p>').join('')+(x.deliveries||[]).map(t=>'<p>'+h(text(t.State))+' · '+h(text(t.Result))+' · 尝试 '+t.Attempts+' 次</p>').join('')+'<p>原页打开当前窗口，请按记录的条件核对。</p>'+button('查看原业务','go',tab);
 d.showModal()
}
async function render(ctx){
 const {api,pane,current,message}=ctx,v=rev;
 const d=await api('overview');if(!current()||v!==rev)return;
 const reset=!el('acContent')||data?.root!==d.root||data?.env!==d.env||data?.csrf!==d.csrf;
 data=d;
 const hash=new URLSearchParams(location.hash.slice(1)),requested=hash.get('view');
 const active=requested==='events'?'events':'rules';
 if(requested==='notify')history.replaceState(null,'','#tab=alert-center&view=rules');
 if(reset){filter='';legacy=false;shell(pane);bind(ctx)}
 if(reset||active!==view){view=active;controls()}
 const queue=d.health?.queue,stats=[['环境',d.env],['评估',d.evaluate?'运行中':'关闭'],['邮件通道',d.notify?'按规则投递':'关闭或未就绪'],['活动对象',(d.activity||[]).reduce((n,r)=>n+r.N,0)],['待投递',queue?.Pending??'未知'],['结果未知',queue?.Unknown??'未知'],['失败',queue?.Failed??'未知']];
 if(d.health?.writeFailures)stats.push(['写入失败',d.health.writeFailures+' 次 · '+stamp(d.health.lastWriteFailure)]);
 el('acTop').innerHTML=stats.map(([k,x])=>'<div><small>'+k+'</small><strong>'+h(x)+'</strong></div>').join('');
 d.zones.forEach(showZone);
 if(view==='events'){
  const list=await api('events?'+filter+(legacy?'&legacy=1':''));if(!current()||v!==rev)return;
  last=list.legacy||list.items||[];
  const box=el('acEvents'),html=last.map(eventHTML).join('')||'本页暂无匹配记录';
  if(box.source!==html){const focus=document.activeElement?.dataset?.key;box.innerHTML=html;box.source=html;if(focus)Array.from(box.querySelectorAll('button')).find(b=>b.dataset.key===focus)?.focus({preventScroll:true})}
  if(d.root){
   const x=await api('deliveries');if(!current()||v!==rev)return;
   el('acDelivery').querySelector('div').textContent=(x.items||[]).map(t=>t.Event+' · '+text(t.State)+' · '+text(t.Result)+' · 尝试 '+t.Attempts+' 次').join('\n')||'暂无投递记录'
  }
 }
 message('本地记录 · '+stamp(Date.now()/1000)+' 刷新，业务截止见各板块。SMTP 接受不代表到达收件箱。')
}
function bind(ctx){
 const {pane,api,message,refresh}=ctx;
 const update=()=>{rev++;refresh(true)};
 pane.oninput=e=>{
  const f=e.target.closest('.ac-zone');if(!f)return;
  f.dirty=true;e.target.removeAttribute('aria-invalid');f.querySelector('output').textContent='尚未保存';summary(f)
 };
 pane.onsubmit=e=>{
  e.preventDefault();const f=e.target;
  if(f.id!=='acFilter')return;
  const x=Object.fromEntries(new FormData(f));
  for(const k of ['from','to'])if(x[k])x[k]=time(x[k]);
  filter=new URLSearchParams(x).toString();update()
 };
 pane.onclick=e=>{
  const b=e.target.closest('[data-ac]');if(!b)return;
  const {ac:a,key:k}=b.dataset;
  if(['reset','save','test','preview'].includes(a)){operate(b.closest('form'),a,ctx).catch(err=>message(err.message));return}
  if(a==='close')el('acSheet').close();
  if(a==='view'||a==='records'||a==='legacy'){
   view=a==='view'?k:'events';legacy=a==='legacy'&&!legacy;filter=a==='records'?'zone='+k:'';
   history.replaceState(null,'','#tab=alert-center&view='+view);controls();el('acEvents').source=null;update()
  }
  if(a==='first'||a==='next'){
   const q=new URLSearchParams(filter);q.delete('before');q.delete('cursor');
   if(a==='next'&&last.length){const r=last.at(-1);q.set('before',r.Latest||r.Ts);q.set('cursor',r.ID)}
   filter=q.toString();update()
  }
  if(a==='detail')detail(k,api).catch(err=>message(err.message));
  if(a==='go'){el('acSheet').close();window.monitorNavigate(k)}
 }
}
register('alert-center',render)
})();
