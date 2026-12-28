'use strict';
(() => {
 const el=id=>document.getElementById(id),state=el('state');
 const earningsOnly=document.body?.dataset?.earningsOnly==='true';
 const messages={AUTH_REQUIRED:'请登录',DENIED:'请重新登录',PASSWORD_WRONG:'当前密码不正确，请重新输入。您仍在登录状态，密码没有修改。',NOT_FOUND:'请重新选择月份',INVALID:'请检查输入',RETRY_LATER:'尝试过于频繁，请稍后重试',OUTCOME_UNKNOWN:'请刷新页面后重新登录；如需帮助，请联系您的合作对接人',UNAVAILABLE:'暂时无法连接，请稍后重试'};
 // Partners never see internal review states. A failed check still shows no
 // amount; only the wording is neutral. Monitor keeps the detailed reasons.
 const again='加载未完成，请刷新页面',updating='统计中';
 const day=n=>new Date(Number(n)*1000).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false}),thisMonth=()=>new Date(Date.now()+8*3600000).toISOString().slice(0,7);
 const phase=v=>v.basis==='fixed-close'?'已出账':v.month===thisMonth()?'本月累计':'账单生成中';
 const updated=list=>{const at=list.filter(v=>v.basis==='current-calculation'&&/^[1-9][0-9]{0,11}$/.test(v.as_of)).map(v=>Number(v.as_of));return at.length?'更新于 '+day(Math.min(...at)):'';};
 let active=true,busy=false,generation=0,page=null,purpose='';
 // Quarter, year and running totals exist only on the formal monthly page.
 const unit=()=>earningsOnly&&el('unit')?.value||'month';
 const periodOf=(m,by)=>by==='all'?'all':by==='year'?m.slice(0,4):m.slice(0,4)+'-Q'+Math.ceil(Number(m.slice(5))/3);
 const periodName=(id,months)=>id==='all'?'累计（'+(months.length>1?months.at(-1)+' 至 ':'')+months[0]+'）':id.includes('-Q')?id.slice(0,4)+' 年第 '+id.slice(6)+' 季度':id+' 年';
 function showUnit(){if(!earningsOnly)return;const by=unit();el('month-field').hidden=by!=='month';el('period-field').hidden=by==='month'||by==='all';el('content-title').textContent=by==='month'?'客户月度汇总':'每月汇总';}
 const forms=earningsOnly?['login','password']:['login','activate','password'];
 const purposes=earningsOnly?['earnings']:['roster','usage','earnings','daily'];
 function wipe(){page=null;el('customers').replaceChildren();el('coverage').textContent='';el('more').hidden=true;if(earningsOnly){el('earnings-summary').hidden=true;el('earnings-total').textContent='—';el('earnings-total-note').textContent='';el('earnings-customer-count').textContent='';}}
 function earningsSummary(items){
  if(!earningsOnly||items.length&&items.every(v=>v.amounts_only))return; // Without a rule there is no share to sum up.
  let total=0n,pending=0;for(const item of items){if(item.estimate_fen===undefined)pending++;else total+=BigInt(item.estimate_fen);}
  const abs=total<0n?-total:total;
  el('earnings-total').textContent=!items.length?'—':pending===items.length?updating:(total<0n?'-¥':'¥')+(abs/100n).toLocaleString('en-US')+'.'+String(abs%100n).padStart(2,'0');
  el('earnings-total-note').textContent=[el('month').value,'人民币',!items.length&&'暂无数据',updated(items)].filter(Boolean).join(' · ');
  el('earnings-label').textContent=!items.length?'可分金额合计':phase(items.find(v=>v.basis==='current-calculation')||items[0])==='本月累计'?'本月累计可分金额':'可分金额合计 · '+phase(items.find(v=>v.basis==='current-calculation')||items[0]);
  el('earnings-customer-count').textContent=pending&&pending<items.length?'共 '+items.length+' 家客户，已统计 '+(items.length-pending)+' 家':items.length+' 家客户';el('earnings-summary').hidden=false;
 }
 function controls(){
  for(const id of ['month','unit','period','more','logout','retry'])if(el(id))el(id).disabled=busy||!active;
  for(const kind of purposes){const button=el('show-'+kind);button.disabled=busy||!active||!el('month').value;button.setAttribute('aria-pressed',String(purpose===kind));}
  for(const name of forms)el(name).querySelector('button').disabled=busy||!active;
 }
 async function send(path,data){
  const read=()=>document.cookie.split('; ').find(x=>x.startsWith('__Host-finance-csrf='))?.split('=')[1]||'';
  // The page token expires while a sign-in page stays open; the page renews it.
  let csrf=read();if(data&&!csrf){try{await fetch('/',{credentials:'same-origin',cache:'no-store'});}catch{throw Error(messages.UNAVAILABLE);}csrf=read();}
  let response,value;
  try{response=await fetch('/api/partner/v1'+path,{method:data?'POST':'GET',credentials:'same-origin',cache:'no-store',headers:data?{'Content-Type':'application/json','X-CSRF-Token':csrf}:{},body:data?JSON.stringify(data):undefined});value=await response.json();}
  catch{throw Error(data?'请刷新页面后再试':messages.UNAVAILABLE);}
  if(!response.ok)throw Object.assign(Error(messages[value.code]||messages.UNAVAILABLE),{status:response.status,code:value.code});return value;
 }
 function fail(e){wipe();purpose='';state.textContent=e.message;if(e.status===401||e.status===403){el('signed-in').hidden=true;el('signed-out').hidden=false;el('month').replaceChildren();if(earningsOnly){el('period').replaceChildren();el('unit').value='month';showUnit();}}}
 // Without a loaded month the page offers a retry. An outage says nothing about
 // the sign-in, so the login form appears only when the server asks for it.
 const unavailable=(text,outage=false)=>{el('signed-in').hidden=false;el('signed-out').hidden=true;if(el('unavailable-title'))el('unavailable-title').textContent=outage?'暂时无法连接':'暂无账务数据';(el('unavailable-note')||el('unavailable')).textContent=text;el('unavailable').hidden=false;el('business').hidden=true;};
 function money(value,scale=1000000n){
  if(typeof value!=='string'||!/^(-?(0|[1-9][0-9]*))$/.test(value)||value==='-0')throw Error(again);
  const n=BigInt(value);if(n<-9223372036854775808n||n>9223372036854775807n)throw Error(again);
  const abs=n<0n?-n:n,cents=(abs*100n+scale/2n)/scale;
  return (n<0n&&cents!==0n?'-¥':'¥')+(cents/100n).toLocaleString('en-US')+'.'+(cents%100n).toString().padStart(2,'0');
 }
 // The summary states amounts only. A null cost means it is still being counted.
 function monthly(item,card,pending=false){
  const m=item.monthly,integer=v=>{if(typeof v!=='string'||!/^(-?(0|[1-9][0-9]*))$/.test(v)||v==='-0'||BigInt(v)<-9223372036854775808n||BigInt(v)>9223372036854775807n)throw Error(again);return BigInt(v);};
  if(!m||typeof m!=='object'||Array.isArray(m)||Object.keys(m).some(k=>!['revenue_micro','cost_micro','profit_micro'].includes(k)))throw Error(again);
  const revenue=integer(m.revenue_micro);let margin=updating;
  if(m.cost_micro===null||m.profit_micro===null){if(m.cost_micro!==null||m.profit_micro!==null)throw Error(again);}
  else if(revenue-integer(m.cost_micro)!==integer(m.profit_micro))throw Error(again);
  else{const profit=integer(m.profit_micro),abs=profit<0n?-profit:profit,n=revenue>0n?(abs*20000n+revenue)/(2n*revenue):0n;margin=revenue>0n?(profit<0n&&n?'-':'')+(n/100n)+'.'+(n%100n).toString().padStart(2,'0')+'%':'—';}
  if(item.estimate_fen!==undefined&&integer(item.estimate_fen)<0n)throw Error(again);
  const grid=document.createElement('div');grid.className='monthly-grid';
  for(const[label,key]of [['消费','revenue_micro'],['成本','cost_micro'],['毛利','profit_micro'],['毛利率','']]){const cell=document.createElement('div'),name=document.createElement('span'),value=document.createElement('strong');name.textContent=label;value.textContent=pending?updating:!key?margin:m[key]===null?updating:money(m[key]);cell.append(name);cell.append(value);grid.append(cell);}
  card.append(grid);
 }
 function render(items,kind){
  for(const item of items){
   const card=document.createElement('details');card.className='customer';
   const hasMonthly=item.monthly!==undefined;
   if(hasMonthly&&kind!=='earnings'||item.amounts_only!==undefined&&(item.amounts_only!==true||!hasMonthly||item.estimate_fen!==undefined))throw Error(again);
   if(kind==='roster'&&(item.usage_micro!==undefined||item.estimate_fen!==undefined)||kind==='usage'&&(item.usage_micro===undefined||item.estimate_fen!==undefined)||kind==='earnings'&&(item.estimate_fen===undefined&&!hasMonthly||item.usage_micro!==undefined))throw Error(again);
   if(kind==='daily'&&(item.usage_micro!==undefined||item.estimate_fen!==undefined||item.estimate_status!==undefined)||kind!=='daily'&&(item.days!==undefined||item.daily_cost_basis!==undefined))throw Error(again);
   const title=document.createElement('summary'),name=document.createElement('span');name.className='customer-name';name.textContent=item.alias;title.append(name);card.append(title);
   if(item.usage_micro!==undefined){const amount=document.createElement('span');amount.className='amount';amount.textContent=money(item.usage_micro)+' 人民币';title.append(amount);}
   if(item.estimate_fen!==undefined){if(item.estimate_status!=='estimate_not_payable')throw Error(again);const amount=document.createElement('span');amount.className='estimate-amount';amount.textContent='可分金额 '+money(item.estimate_fen,100n)+' 人民币';title.append(amount);}
   if(hasMonthly){if(item.estimate_status!=='estimate_not_payable')throw Error(again);if(item.estimate_fen===undefined&&!item.amounts_only){const amount=document.createElement('span');amount.className='estimate-amount';amount.textContent='可分金额 '+updating;title.append(amount);}monthly(item,card);card.open=true;}
   const status=document.createElement('span');status.className='customer-status';status.textContent=item.month+' · '+(item.amounts_only?'':({roster:'客户信息',usage:'客户消费',earnings:'可分金额',daily:'消费明细'}[kind])+(kind==='earnings'?' · ':''))+(kind==='earnings'?phase(item):'');title.append(status);
   if(kind==='earnings'){const help=document.createElement('p');help.className='review-help';help.textContent='需要帮助，请联系您的合作对接人。';card.append(help);}
   if(item.basis==='current-calculation'){
    const from=Date.parse(item.month+'-01T00:00:00+08:00')/1000;
    if(typeof item.as_of!=='string'||!/^[1-9][0-9]*$/.test(item.as_of)||BigInt(item.as_of)>253402300799n||!Number.isFinite(from)||BigInt(item.as_of)<BigInt(from))throw Error(again);
    const stamp=document.createElement('p');stamp.className='as-of';stamp.textContent='更新于 '+day(item.as_of)+'（北京时间）';card.append(stamp);
   }else if(item.basis!=='fixed-close'||item.as_of)throw Error(again);
   if(kind==='daily'){
    card.open=true;
    if(item.basis!=='current-calculation'||!['before_company_adjustments','after_company_adjustments'].includes(item.daily_cost_basis)||!Array.isArray(item.days)||!item.days.length||item.days.length>31)throw Error(again);
    const count=document.createElement('span');count.className='daily-count';count.textContent=item.days.length+' 天组织日报 · 人民币';title.append(count);
    const labels={known:'',provisional:updating,partial:updating,unavailable:'暂无数据',allocated:'',estimated:updating,pending:updating,not_applicable:'不适用'};
    const wrap=document.createElement('div');wrap.className='daily-scroll';const table=document.createElement('table');table.className='daily-table';
    const head=document.createElement('tr');for(const text of ['北京时间','消费','成本']){const th=document.createElement('th');th.textContent=text;head.append(th);}table.append(head);
    let previous='';
    for(const d of item.days){
     const stamp=Date.parse(d.day+'T00:00:00+08:00');
     if(typeof d.day!=='string'||!/^\d{4}-\d{2}-\d{2}$/.test(d.day)||!Number.isFinite(stamp)||new Date(stamp+8*3600000).toISOString().slice(0,10)!==d.day||d.day.slice(0,7)!==item.month||d.day<=previous||d.day<item.from||d.day>=item.until)throw Error(again);previous=d.day;
     const row=document.createElement('tr'),date=document.createElement('td');date.textContent=d.day;row.append(date);
     for(const [field,status,known,missing]of [['revenue_micro','revenue_status',['known','provisional'],['partial','unavailable']],['cost_micro','cost_status',['allocated','estimated','provisional'],['pending','not_applicable']]]){
      const td=document.createElement('td'),quality=d[status],value=d[field];
      if(known.includes(quality)){if(typeof value!=='string'||!/^(-?(0|[1-9][0-9]*))$/.test(value)||value==='-0'||BigInt(value)<-9223372036854775808n||BigInt(value)>9223372036854775807n)throw Error(again);td.textContent=money(value)+(labels[quality]?' · '+labels[quality]:'');}
      else if(missing.includes(quality)&&value===null)td.textContent=labels[quality];else throw Error(again);
      row.append(td);
     }
     table.append(row);
    }
    wrap.append(table);card.insertBefore(wrap,card.children[1]);
   }
   el('customers').append(card);
  }
 }
 // Totals are the months added up as shown; a month in between without data is
 // named instead of being counted as zero.
 async function loadPeriod(){
  if(busy||!active)return;
  const current=++generation,by=unit();purpose='earnings';busy=true;wipe();controls();
  try{
   const data=await send('/me/totals');if(!active||current!==generation)return;
   if(!Array.isArray(data.months)||data.months.length>120)throw Error(again);
   const integer=v=>{if(typeof v!=='string'||!/^(0|-?[1-9][0-9]*)$/.test(v))throw Error(again);return BigInt(v);},seen=new Set();
   for(const v of data.months){
    if(!/^\d{4}-(0[1-9]|1[0-2])$/.test(v.month)||seen.has(v.month)||!['fixed-close','current-calculation'].includes(v.basis)||!(v.customers>0)||!(v.pending>=0&&v.pending<=v.customers)||integer(v.estimate_fen)<0n||v.amounts_only!==undefined&&(v.amounts_only!==true||v.estimate_fen!=='0'||v.pending!==0))throw Error(again);seen.add(v.month);
    if((v.cost_micro===null)!==(v.profit_micro===null)||v.cost_micro!==null&&integer(v.revenue_micro)-integer(v.cost_micro)!==integer(v.profit_micro))throw Error(again);
   }
   const all=[...data.months].sort((a,b)=>a.month<b.month?1:-1);
   if(!all.length){state.textContent='暂无可查看的数据。';return;}
   const names=all.map(v=>v.month),ids=[...new Set(names.map(m=>periodOf(m,by)))],box=el('period'),old=box.value,wanted=periodOf(el('month').value||names[0],by);
   box.replaceChildren();for(const id of ids){const o=document.createElement('option');o.value=id;o.textContent=periodName(id,names);box.append(o);}
   const chosen=box.value=ids.includes(old)?old:ids.includes(wanted)?wanted:ids[0],items=all.filter(v=>periodOf(v.month,by)===chosen),name=periodName(chosen,names);
   const missing=[];for(let m=names.at(-1);m<names[0];){if(!seen.has(m)&&periodOf(m,by)===chosen)missing.push(m);const n=Number(m.slice(0,4))*12+Number(m.slice(5));m=Math.floor(n/12)+'-'+String(n%12+1).padStart(2,'0');}
   const add=(list,key)=>{let n=0n;for(const v of list){if(v[key]===null)return null;n+=integer(v[key]);}return String(n);};
   const ruled=items.filter(v=>!v.amounts_only),open=ruled.filter(v=>v.basis==='current-calculation'),fixed=ruled.filter(v=>v.basis==='fixed-close'),waiting=ruled.filter(v=>v.pending).map(v=>v.month).reverse(),unknown=ruled.every(v=>v.pending===v.customers),share=list=>money(add(list,'estimate_fen'),100n);
   const card=(title,text,small,v,pick)=>{
    const box=document.createElement('details'),head=document.createElement('summary');box.className='customer';box.open=true;
    for(const[css,value]of [['customer-name',title],['estimate-amount',text],['customer-status',small]]){if(!value)continue;const n=document.createElement('span');n.className=css;n.textContent=value;head.append(n);}
    box.append(head);monthly({month:v.month,monthly:{revenue_micro:v.revenue_micro??'0',cost_micro:v.cost_micro,profit_micro:v.profit_micro}},box,v.revenue_micro===null);
    if(pick){const b=document.createElement('button');b.type='button';b.className='secondary month-open';b.textContent='查看客户明细';b.addEventListener('click',()=>{if(busy||!active)return;el('unit').value='month';el('month').value=v.month;showUnit();void load(false,'earnings');});box.append(b);}
    el('customers').append(box);
   };
   const total={revenue_micro:add(items,'revenue_micro'),cost_micro:add(items,'cost_micro'),profit_micro:add(items,'profit_micro')};
   if(items.length>1)card('合计',!ruled.length?'':unknown?'可分金额 '+updating:'可分金额 '+share(ruled)+' 人民币',name,total);
   for(const v of items)card(v.month,v.amounts_only?'':v.pending===v.customers?'可分金额 '+updating:'可分金额 '+share([v])+' 人民币',v.customers+' 家客户 · '+phase(v)+(v.pending&&v.pending<v.customers?' · 已统计 '+(v.customers-v.pending)+' 家':''),v,true);
   el('earnings-total').textContent=unknown?updating:share(ruled);
   el('earnings-label').textContent='可分金额合计'+(!open.length?' · 已出账':ruled.some(v=>phase(v)==='本月累计')?' · 含本月累计':'');
   el('earnings-total-note').textContent=[name,'人民币',open.length&&fixed.length&&'已出账 '+share(fixed)+' + '+(open.every(v=>phase(v)==='本月累计')?'本月累计 ':'账单生成中 ')+share(open),waiting.length&&waiting.join('、')+' 部分客户统计中',(missing.length||ruled.length<items.length)&&'包含 '+ruled.map(v=>v.month).reverse().join('、'),updated(open)].filter(Boolean).join(' · ');
   el('earnings-customer-count').textContent=ruled.length+' 个月';el('earnings-summary').hidden=!ruled.length;state.textContent='数据已加载。';page=data;
  }catch(e){if(active&&current===generation)fail(e);}finally{if(current===generation){busy=false;controls();}}
 }
 async function load(append=false,kind=purpose){
  if(busy||!active||!el('month').value||!purposes.includes(kind))return;
  const current=++generation;purpose=kind;busy=true;if(!append)wipe();controls();
  try{
   const q=new URLSearchParams({month:el('month').value,limit:kind==='daily'?'5':earningsOnly?'100':'25'});
   if(append){if(!page)return;q.set('view',page.view);q.set('cursor',page.next_cursor);}
   let data=await send('/me/'+kind+'?'+q.toString());
   if(!active||current!==generation)return;
   if(data.month!==el('month').value||!Array.isArray(data.items))throw Error(again);
   if(earningsOnly){
    // Sum every authorized page of one pinned view, never just the first page
    // or a different purpose. A failed/mixed/oversized view shows no total.
    const selected=el('month').value,view=data.view,items=[],refs=new Set(),cursors=new Set();
    if(typeof view!=='string'||! /^[a-f0-9]{64}$/.test(view))throw Error(again);
    for(let count=0;;count++){
     if(count>=50||data.view!==view||data.month!==selected||!Array.isArray(data.items)||data.items.length>100||typeof data.next_cursor!=='string'||data.next_cursor!==''&&! /^[a-f0-9]{64}$/.test(data.next_cursor))throw Error(again);
     for(const item of data.items){if(typeof item.ref!=='string'||! /^[a-f0-9]{32}$/.test(item.ref)||refs.has(item.ref)||item.month!==selected)throw Error(again);refs.add(item.ref);items.push(item);}
     if(!data.next_cursor)break;
     if(cursors.has(data.next_cursor))throw Error(again);cursors.add(data.next_cursor);
     data=await send('/me/earnings?'+new URLSearchParams({month:selected,limit:'100',view,cursor:data.next_cursor}));
     if(!active||current!==generation)return;
    }
    page=data;render(items,'earnings');earningsSummary(items);el('more').hidden=true;state.textContent=items.length?'数据已加载。':'暂无可查看的数据。';return;
   }
   page=data;render(data.items,kind);el('more').hidden=!data.next_cursor;
   state.textContent=data.items.length?'客户信息已加载。':'暂无可查看的数据。';
  }catch(e){if(active&&current===generation)fail(e);}finally{if(current===generation){busy=false;controls();}}
 }
 // Refreshing also reads the month list again: a month can appear, or stop being
 // available, while the page is open. The selected month is kept when possible.
 async function refresh(wanted=''){
  const current=++generation;purpose='';wipe();el('unavailable').hidden=true;
  try{
   await send('/me');if(!active||current!==generation)return;
   el('signed-in').hidden=false;el('signed-out').hidden=true;if(el('account-bar'))el('account-bar').hidden=false;state.textContent='已登录';el('month').replaceChildren();
   let result;try{result=await send('/me/months');}catch(e){if(e.status===404){unavailable('暂无可查看的账务数据，请稍后再查。');return;}throw e;}
   if(!active||current!==generation)return;
   for(const month of [...result.months].sort().reverse()){const option=document.createElement('option');option.value=month;option.textContent=month;el('month').append(option);}
   el('business').hidden=!result.months.length;
   if(!result.months.length)unavailable('暂无可查看的账务数据，请稍后再查。');
   else if(earningsOnly){
    const gone=wanted&&!result.months.includes(wanted);if(wanted&&!gone)el('month').value=wanted;
    showUnit();busy=false;if(unit()!=='month'){await loadPeriod();return;}await load(false,'earnings');
    if(gone&&active&&page)state.textContent='已为您显示最新月份。';
   }
   else state.textContent='选择月份，查看客户与收益。';
  }catch(e){if(active&&current===generation){fail(e);if(e.status!==401&&e.status!==403)unavailable('请稍后点“重新查询”。',true);}}
 }
 for(const name of forms){
  const form=el(name);
  form.addEventListener('submit',async event=>{
   event.preventDefault();if(busy||!active)return;
   const note=name==='password'&&el('password-note');if(note)note.textContent='';
   busy=true;generation++;if(!note)wipe();controls();
   const data=Object.fromEntries(new FormData(form));form.reset();
   try{await send('/auth/'+name,data);if(!active)return;if(name==='login'){await refresh();}else if(name==='activate'){state.textContent='激活完成，请登录';}else{location.replace('/');}}
   catch(e){if(active){if(note&&['PASSWORD_WRONG','INVALID','RETRY_LATER'].includes(e.code))note.textContent=e.message;else{fail(e);if(name==='login'&&e.code==='AUTH_REQUIRED')state.textContent='账号或密码不正确，请重新输入。';}}}finally{busy=false;controls();}
  });
 }
 el('logout').addEventListener('click',async()=>{
  if(busy||!active)return;busy=true;generation++;wipe();controls();
  try{await send('/auth/logout',{});if(active)location.replace('/');}catch(e){if(active)fail(e);}finally{busy=false;controls();}
 });
 el('month').addEventListener('change',()=>{generation++;busy=false;purpose='';wipe();if(earningsOnly){void load(false,'earnings');}else{controls();state.textContent='月份已变化，请选择要查询的内容。';}});
 if(earningsOnly){
  el('unit').addEventListener('change',()=>{generation++;busy=false;purpose='';wipe();showUnit();void(unit()==='month'?load(false,'earnings'):loadPeriod());});
  el('period').addEventListener('change',()=>{generation++;busy=false;purpose='';void loadPeriod();});
 }
 const reload=()=>{if(busy||!active)return;busy=true;controls();void refresh(el('month').value).finally(()=>{busy=false;controls();});};
 for(const kind of purposes)el('show-'+kind).addEventListener('click',()=>earningsOnly?reload():load(false,kind));
 el('retry')?.addEventListener('click',reload);
 el('more').addEventListener('click',()=>load(true));
 window.addEventListener('pagehide',()=>{active=false;generation++;wipe();el('month').replaceChildren();el('signed-in').hidden=true;for(const name of forms)el(name).reset();controls();});
 window.addEventListener('pageshow',event=>{if(event.persisted)location.reload();});
 busy=true;controls();refresh().finally(()=>{busy=false;controls();});
})();
