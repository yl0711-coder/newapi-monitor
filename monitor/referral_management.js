'use strict';
(() => {
  const el=id=>document.getElementById(id), node=(tag,text='')=>{const n=document.createElement(tag);n.textContent=text;return n;};
  if(!el('tab-referral'))return;
  let cache=null, loading=null, sequence=0, editor=null, editsLogin=false, detail=null, detailEarnings=null, groupList=null, passwordFor=null, saving=false, uncertain=false, popup=null, returnFocus=null, active=true;
  const lockedGroups=new Set();
  const groupDrafts=new Map();
  const enabled=()=>document.documentElement.dataset.referralEnabled==='true' && typeof IS_ROOT!=='undefined' && IS_ROOT;
  const today=new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Shanghai',year:'numeric',month:'2-digit'}).formatToParts(new Date());
  const thisMonth=today.find(v=>v.type==='year').value+'-'+today.find(v=>v.type==='month').value;
  el('partner-month').value=thisMonth;
  const month=()=>el('partner-month').value,unit=()=>el('partner-unit').value||'month';
  // The same three controls sit above the list and inside the details.
  const viewControls=[['partner-unit','partner-detail-unit'],['partner-month','partner-detail-month'],['partner-period','partner-detail-range']];
  const periodOf=(m,by)=>by==='all'?'all':by==='year'?m.slice(0,4):m.slice(0,4)+'-Q'+Math.ceil(Number(m.slice(5))/3);
  const periodName=(id,months)=>id==='all'?'累计（'+(months.length>1?months.at(-1)+' 至 ':'')+months[0]+'）':id.includes('-Q')?id.slice(0,4)+' 年第 '+id.slice(6)+' 季度':id+' 年';
  const viewKey=()=>unit()+'|'+month()+'|'+(unit()==='month'?'':el('partner-period').value);
  function syncView(){
    const by=unit(),box=el('partner-period'),copy=el('partner-detail-range');
    el('partner-month').hidden=el('partner-detail-month').hidden=by!=='month';box.hidden=copy.hidden=by==='month'||by==='all';
    copy.replaceChildren(...[...box.children].map(o=>{const v=node('option',o.textContent);v.value=o.value;return v;}));
    for(const[from,to]of viewControls)el(to).value=el(from).value;
  }
  // Fill the period list from the months that exist and keep the chosen one.
  function pickPeriod(months){
    const by=unit(),box=el('partner-period'),ids=[...new Set(months.map(m=>periodOf(m,by)))],old=box.value,wanted=periodOf(month(),by);
    box.replaceChildren(...ids.map(id=>{const o=node('option',periodName(id,months));o.value=id;return o;}));
    box.value=ids.includes(old)?old:ids.includes(wanted)?wanted:ids[0];
    return {id:box.value,name:periodName(box.value,months),months:months.filter(m=>periodOf(m,by)===box.value)};
  }
  const form=el('partner-form');
  const message=(text='')=>{el('partner-message').textContent=text;el('partner-message').hidden=!text;};
  const money=value=>{
    if(typeof value!=='string'||! /^-?(?:0|[1-9]\d*)$/.test(value))return '待更新';
    const n=BigInt(value),abs=n<0n?-n:n,cents=(abs+5000n)/10000n;
    return (n<0n&&cents?'-¥':'¥')+(cents/100n).toLocaleString('en-US')+'.'+String(cents%100n).padStart(2,'0');
  };
  const fen=value=>typeof value==='string'?money(value==='0'?value:value+'0000'):'待确认';
  const automaticText={RECON_UNAVAILABLE:'暂时连不上对账程序',RECON_INVALID:'对账返回的数据未通过核对',SOURCE_NOT_REGISTERED:'对账来源还没有登记',DIRECTORY_UNAVAILABLE:'客户资料暂时读不到',NOT_READY:'本月还没有可用的分账设置',OVERLAP:'有客户本月已计入另一个代理商，请先在原代理商里重新计算本月',RETRYING:'本次更新未完成，会自动重试'};
  const stateText={not_closed:'对账未定稿',not_generated:'未生成',paused:'已暂停显示'};
  const earningsText=v=>!v?'—':!['shown','provisional'].includes(v.state)?stateText[v.state]||'待核对':!v.customers?'无客户':!v.method?'待定'+(v.state==='provisional'?'（未定稿）':''):(notes=>(v.pending===v.customers?'待确认':fen(v.estimate_fen))+(notes.length?'（'+notes.join('，')+'）':''))([v.state==='provisional'&&'未定稿',v.pending&&v.pending!==v.customers&&'另 '+v.pending+' 家待确认'].filter(Boolean));
  const stamp=v=>new Date(Number(v)*1000).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false});
  const rate=v=>v==null?'待配置':String(BigInt(v)/100n)+(BigInt(v)%100n?'.'+String(BigInt(v)%100n).padStart(2,'0'):'')+'%';
  // Gross margin with two decimals. It has no meaning without positive revenue.
  const margin=(profit,revenue)=>{
    if(typeof profit!=='string'||typeof revenue!=='string'||BigInt(revenue)<=0n)return '—';
    const p=BigInt(profit),r=BigInt(revenue),abs=p<0n?-p:p,n=(abs*20000n+r)/(2n*r);
    return (p<0n&&n?'-':'')+String(n/100n)+'.'+String(n%100n).padStart(2,'0')+'%';
  };
  const method=v=>v==='profit'?'毛利分账':v==='revenue'?'消费分账':v==='paid'?'历史实付口径':'待配置';
  // A month or partner without a rule has amounts but no share at all.
  const rule=v=>v.method?method(v.method)+' '+rate(v.rate_bps):'分配规则待定';
  const customers=id=>cache?.customers.filter(c=>c.agency_id===id)||[];
  const sum=(rows,field='revenue_micro')=>{let n=0n;for(const r of rows){if(r[field]==null)return null;n+=BigInt(r[field]);}return String(n);};
  // A generated or running month has its own customers and amounts. Only
  // without one do the figures come from the customers linked right now.
  const hasEarnings=v=>!!v&&['shown','paused','provisional'].includes(v.state);
  // A period adds the months exactly as each month shows them. Months without
  // an amount are named as missing instead of being counted as zero.
  function periodFigures(id){
    const rows=(cache.history.agencies[id]||[]).filter(v=>cache.view.months.includes(v.month)),counted=rows.filter(hasEarnings),ruled=counted.filter(v=>v.method);
    const add=list=>String(list.reduce((n,v)=>n+BigInt(v.estimate_fen||0),0n)),running=ruled.filter(v=>v.state==='provisional'),pending=ruled.filter(v=>v.pending);
    return {rows,counted,ruled,open:counted.filter(v=>!v.method).map(v=>v.month).reverse(),missing:rows.filter(v=>!hasEarnings(v)).map(v=>v.month).reverse(),paused:counted.filter(v=>v.state==='paused').map(v=>v.month).reverse(),
      pending:pending.map(v=>v.month).reverse(),unknown:ruled.length>0&&ruled.every(v=>v.customers>0&&v.pending===v.customers),hasRunning:running.length>0,
      share:add(ruled),fixed:add(ruled.filter(v=>v.state!=='provisional')),running:add(running),hasFixed:running.length<ruled.length,
      revenue_micro:counted.length?sum(counted):null,cost_micro:counted.length?sum(counted,'cost_micro'):null,profit_micro:counted.length?sum(counted,'profit_micro'):null};
  }
  // A stopped partner, or one without customers, is not waiting for amounts.
  const expects=(a,v)=>v.counted.length>0||a.enabled&&customers(a.id).length>0;
  const someMonths=list=>list.length>3?list.length+' 个月':list.join('、');
  const splitText=v=>!v.hasRunning?'':v.hasFixed?'已定稿 '+fen(v.fixed)+' + 未定稿 '+fen(v.running):'未定稿，金额会变化';
  const periodNotes=v=>[splitText(v),v.ruled.length&&v.open.length&&someMonths(v.open)+' 分配规则待定，未计入',v.pending.length&&!v.unknown&&someMonths(v.pending)+' 有客户待确认，未计入',v.missing.length&&'缺 '+someMonths(v.missing)+'，未计入'].filter(Boolean);
  const periodShare=v=>!v.counted.length?'没有金额':!v.ruled.length?'待定':v.unknown?'待确认':fen(v.share);
  const periodAmount=(v,key)=>v.counted.length?amount(v,key):'—';
  // A customer already inside another agency's result is never added twice.
  const figures=a=>{if(hasEarnings(a.earnings))return a.earnings;const rows=customers(a.id).filter(c=>!c.counted_elsewhere);return rows.length?{revenue_micro:sum(rows),cost_micro:sum(rows,'cost_micro'),profit_micro:sum(rows,'profit_micro')}:{revenue_micro:'0',cost_micro:'0',profit_micro:'0'};};
  // No revenue means nothing was read yet; revenue without cost waits for the bill.
  const amount=(v,key)=>v[key]==null?(v.revenue_micro==null?'待更新':'待确认'):money(v[key]);
  const groupName=id=>cache?.customers.find(c=>c.group_id===id)?.name||groupList?.find(g=>String(g.id)===id)?.name||'分组 #'+id;
  const actionButton=(label,fn)=>{const b=node('button',label);b.type='button';b.className='partner-text-button';b.addEventListener('click',fn);return b;};
  const request=async(path,body,key,base='/api/referral/v1/management')=>{
    let response,value;
    const readCSRF=()=>document.cookie.split('; ').find(v=>v.startsWith('__Host-monitor_referral_csrf='))?.split('=')[1]||'';
    // A page left open for hours: any read continues the access of this login.
    if(body&&!readCSRF()){try{await fetch('/api/referral/v1/session',{credentials:'same-origin',cache:'no-store',headers:{Accept:'application/json'}});}catch{throw Error('网络异常，内容尚未提交，请稍后再试');}}
    const csrf=readCSRF();
    try{response=await fetch(base+path,{method:body?'POST':'GET',credentials:'same-origin',cache:'no-store',headers:body?{'Content-Type':'application/json','X-Referral-CSRF':csrf,'Idempotency-Key':key}:{},body:body?JSON.stringify(body):undefined});value=await response.json();}
    catch{if(body)uncertain=true;throw Error(body?'保存结果暂无法确认，请勿重复提交。操作号：'+key:'读取失败，请稍后刷新');}
    if(!response.ok){if(body&&value.code==='RECONCILE')uncertain=true;const error=Error((response.status===401?'登录已过期，请重新登录':value.code==='AUTH_REQUIRED'||!body&&value.code==='DENIED'?'当前账号没有开通代理商管理。如果之前可以使用，请点右上角“退出登录”后重新登录':value.code==='STALE'?'内容刚被更新过，请关闭窗口、刷新后再改':value.error||'操作失败')+(uncertain?'；操作号：'+key:''));error.status=response.status;if(response.status===401&&!body)location.href='/login';throw error;}return value;
  };
  // When the amounts on screen were calculated. A failed check leaves older
  // amounts in place, so this is not the time of the last check.
  function amountTime(){
    const rows=(cache.view?cache.agencies.flatMap(a=>periodFigures(a.id).counted):cache.agencies.map(a=>a.earnings).filter(hasEarnings)),open=rows.filter(v=>v.state==='provisional'&&Number(v.recorded_at)>0);
    return open.length?'未定稿金额更新于 '+stamp(Math.min(...open.map(v=>Number(v.recorded_at)))):rows.length&&rows.every(v=>v.state!=='provisional')?'金额已定稿':'';
  }
  function draw(){
    if(!active||!cache)return;
    const q=el('partner-search').value.trim().toLocaleLowerCase(),items=cache.agencies.filter(a=>(a.name+' '+a.logins).toLocaleLowerCase().includes(q));
    el('partner-total').textContent=String(cache.agencies.length);
    el('partner-customers').textContent=String(cache.customers.length);
    const period=cache.view?cache.agencies.map(a=>periodFigures(a.id)):null;
    const all=period?period.filter(v=>v.counted.length):cache.agencies.map(figures);el('partner-income').textContent=amount({revenue_micro:sum(all)},'revenue_micro');
    if(period){
      const add=key=>String(all.reduce((n,v)=>n+BigInt(v[key]),0n)),ruled=all.filter(v=>v.ruled.length),known=ruled.filter(v=>!v.unknown),undecided=all.filter(v=>v.open.length).length,late=period.filter((v,i)=>v.missing.length&&expects(cache.agencies[i],v)).length;
      if(!all.length)el('partner-income').textContent='—';
      el('partner-share').textContent=!ruled.length?'—':!known.length?'待确认':fen(add('share'));
      el('partner-share-note').textContent=[splitText({hasRunning:all.some(v=>v.hasRunning),hasFixed:all.some(v=>v.hasFixed),fixed:add('fixed'),running:add('running')})||'全部代理商',all.some(v=>v.pending.length)&&'有客户待确认，未计入',late&&late+' 位代理商缺月份，未计入',undecided&&undecided+' 位代理商有月份分配规则待定，未计入'].filter(Boolean).join(' · ');
      el('partner-income-period').textContent=cache.view.name+' · 人民币';
    }else{
    const counted=cache.agencies.map(a=>a.earnings).filter(hasEarnings),share=counted.filter(v=>v.method),undecided=counted.filter(v=>!v.method&&v.customers).length,waiting=share.reduce((n,v)=>n+v.pending,0);
    el('partner-share').textContent=share.some(v=>v.customers>v.pending)?fen(String(share.reduce((n,v)=>n+BigInt(v.estimate_fen||0),0n))):waiting?'待确认':'—';
    el('partner-share-note').textContent=(share.some(v=>v.state==='provisional')?'未定稿，金额会变化':'全部代理商')+(waiting?' · '+waiting+' 家待确认未计入':'')+(undecided?' · '+undecided+' 位代理商分配规则待定，未计入':'');
    el('partner-income-period').textContent=cache.month+' · 人民币';
    }
    const auto=cache.automatic,at=amountTime();el('partner-automatic').textContent=(at&&auto?at+' · ':at)+(!auto?'':!auto.enabled?'自动收益未启动：请检查代理商模块的对账和客户目录配置':auto.checked_at==='0'?'自动收益：等待首次检查对账数据':'自动收益：上次检查 '+stamp(auto.checked_at)+(auto.problem?' · '+(automaticText[auto.problem]||automaticText.RETRYING):' · 正常'));
    el('partner-list-count').textContent=' · '+items.length+' 位';
    const tbody=el('partner-rows');tbody.replaceChildren();
    for(const a of items){const tr=node('tr'),name=node('td'),identity=node('div'),avatar=node('span',[...a.name][0]||'代');identity.className='partner-name-cell';avatar.className='partner-avatar';identity.append(avatar,node('b',a.name));if(!a.enabled){const tag=node('span','已停用');tag.className='partner-state-tag';identity.append(tag);tr.className='partner-stopped';}name.append(identity);tr.append(name,node('td',a.logins||(cache.can_grant?'未开通':'—')));
      const m=node('td'),tag=node('span',rule(a));tag.className='partner-method-tag';m.append(tag);
      // Generated months keep the rule and customers they were calculated with.
      const total=cache.view?periodFigures(a.id):null,v=total||figures(a),fixed=!total&&['shown','paused'].includes(a.earnings?.state),note=(td,text)=>{const small=node('small',text);small.className='partner-cell-note';td.append(small);};
      if(fixed&&rule(v)!==rule(a))note(m,v.method?'本月按 '+rule(v):'本月'+rule(v));
      tr.append(m);
      if(total){for(const text of [String(customers(a.id).length)+' 家',periodAmount(v,'revenue_micro'),periodAmount(v,'cost_micro'),periodAmount(v,'profit_micro'),margin(v.profit_micro,v.revenue_micro),periodShare(v)]){const td=node('td',text);td.className='right num';tr.append(td);}for(const text of periodNotes(expects(a,v)?v:{...v,missing:[]}))note(tr.lastElementChild,text);}
      else for(const text of [String(customers(a.id).length)+' 家',amount(v,'revenue_micro'),amount(v,'cost_micro'),amount(v,'profit_micro'),margin(v.profit_micro,v.revenue_micro),earningsText(a.earnings)]){const td=node('td'),cut=text.indexOf('（');td.textContent=cut<0?text:text.slice(0,cut);if(cut>=0)note(td,text.slice(cut));td.className='right num';tr.append(td);if(fixed&&tr.children.length===4&&v.customers!==customers(a.id).length)note(td,'本月计 '+v.customers+' 家');}
      const ops=node('td'),box=node('div');box.className='partner-row-actions';box.append(actionButton('详情',()=>showDetail(a)));if(cache.can_manage)box.append(actionButton('编辑',()=>showEditor(a)));ops.append(box);tr.append(ops);tbody.append(tr);
    }
    if(!items.length){const tr=node('tr'),td=node('td',q?'没有匹配的代理商':'还没有代理商，点击右上方“添加代理商”开始');td.colSpan=10;td.className='partner-empty';tr.append(td);tbody.append(tr);}
    el('partner-add').disabled=saving||uncertain||!enabled()||!cache.can_manage;
    el('partner-add').hidden=!cache.can_manage;
  }
  async function load(force=false){
    if(!active)return null;
    if(!enabled()){message('当前账号没有代理商管理权限');return null;}
    const selected=month();if(!/^\d{4}-(0[1-9]|1[0-2])$/.test(selected)){message('请选择有效月份');return null;}
    const key=viewKey();
    if(!force&&cache?.key===key)return cache;
    if(!force&&loading?.key===key)return loading.promise;
    const n=++sequence;
    if(cache)el('partner-automatic').textContent='正在读取最新金额…';
    const promise=(async()=>{try{
      const [value,history]=await Promise.all([request('/agencies?month='+selected),unit()==='month'?null:request('/months')]);
      if(!active||n!==sequence||key!==viewKey())return null;
      if(value.month!==selected||value.currency!=='CNY'||!Array.isArray(value.agencies)||!Array.isArray(value.customers)||!Array.isArray(value.groups))throw Error('代理商数据格式异常，请刷新');
      if(history&&(history.currency!=='CNY'||!Array.isArray(history.months)||!history.months.length||!history.agencies||value.agencies.some(a=>!Array.isArray(history.agencies[a.id]))))throw Error('代理商数据刚有变化，请刷新');
      value.history=history;value.view=history?pickPeriod(history.months):null;value.key=viewKey();syncView();
      cache=value;message();draw();mountPickers();
      if(detail){const current=value.agencies.find(a=>a.id===detail.id);if(current)showDetail(current);else closeDetail();}
      return value;
    }catch(e){if(active&&n===sequence){cache=null;el('partner-automatic').textContent='';el('partner-total').textContent='—';el('partner-customers').textContent='—';el('partner-income').textContent='—';el('partner-share').textContent='—';el('partner-rows').replaceChildren();message(e.message);closeDetail();closePopup();for(const host of document.querySelectorAll('[data-partner-group]')){if([401,403,404].includes(e.status)){host.replaceChildren(node('span','—'));}else{for(const input of host.querySelectorAll('input,button'))input.disabled=true;const note=host.querySelector('.partner-picker-status');if(note)note.textContent='本次读取失败，已显示的关联未被清空；暂不允许保存';}}}return null;}
    finally{if(loading?.generation===n)loading=null;}})();
    loading={key,promise,generation:n};return promise;
  }
  const closePopup=()=>{if(popup){popup.input.setAttribute('aria-expanded','false');popup.input.removeAttribute('aria-activedescendant');popup.menu.remove();popup=null;}};
  const positionPopup=()=>{if(!popup)return;const {input,menu,height}=popup;if(!input.isConnected){closePopup();return;}const rect=input.getBoundingClientRect();if(rect.bottom<0||rect.top>window.innerHeight){closePopup();return;}const width=Math.min(Math.max(rect.width,240),window.innerWidth-24);menu.style.width=width+'px';menu.style.left=Math.max(12,Math.min(rect.left,window.innerWidth-width-12))+'px';menu.style.top=(rect.bottom+height+6>window.innerHeight?Math.max(12,rect.top-height-6):rect.bottom+6)+'px';};
  const binding=gid=>cache?.groups.find(g=>g.group_id===String(gid)&&g.directory_epoch===cache.directory_epoch)||{agency_id:'',revision:'0'};
  function mountPicker(host){
    const gid=host.dataset.partnerGroup;if(!/^[1-9]\d*$/.test(gid)||!cache)return;
    host.replaceChildren();const old=binding(gid),box=node('div'),wrap=node('div'),input=node('input'),chevron=node('span','⌄'),save=node('button','保存'),notice=node('div');
    box.className='partner-picker';wrap.className='partner-picker-input';input.className='uinput';input.placeholder='搜索并选择代理商';input.autocomplete='off';input.setAttribute('role','combobox');input.setAttribute('aria-label','选择代理商');input.setAttribute('aria-expanded','false');input.setAttribute('aria-autocomplete','list');
    const draft=groupDrafts.get(gid);
    if(draft&&draft.revision!==old.revision)groupDrafts.delete(gid);
    let selected=draft&&draft.revision===old.revision?draft.selected:old.agency_id;
    const display=id=>cache.agencies.find(a=>a.id===id)?.name||(id?'关联代理当前不可用':'未关联代理商');
    input.value=draft&&draft.revision===old.revision?draft.text:display(selected);save.type='button';save.className='partner-picker-save';notice.className='partner-picker-status';notice.setAttribute('role','status');save.disabled=true;if(!cache.can_manage){host.append(node('span',input.value));return;}
    const update=()=>{save.disabled=selected===undefined||selected===old.agency_id||lockedGroups.has(gid)||uncertain;input.disabled=lockedGroups.has(gid)||uncertain;};
    const choose=id=>{selected=id;input.value=display(id);groupDrafts.set(gid,{selected,text:input.value,revision:old.revision});closePopup();update();};
    const open=()=>{
      closePopup();const menu=node('div');menu.className='partner-picker-menu';menu.setAttribute('role','listbox');menu.id='partner-listbox-'+gid;
      const q=input.value===display(old.agency_id)?'':input.value.trim().toLocaleLowerCase();
      const options=[{id:'',name:'未关联代理商',logins:''},...cache.agencies.filter(a=>a.enabled)].filter(a=>(a.name+' '+a.logins).toLocaleLowerCase().includes(q)).slice(0,50);
      let index=0;const buttons=[];
      // Scroll only the popup, not its table/page ancestors. scrollIntoView()
      // can scroll the document and immediately trigger the outside-scroll
      // handler, closing a perfectly valid search result.
      const highlight=()=>buttons.forEach((b,i)=>{b.setAttribute('aria-selected',String(i===index));if(i===index){input.setAttribute('aria-activedescendant',b.id);const top=b.offsetTop,bottom=top+b.offsetHeight;if(top<menu.scrollTop)menu.scrollTop=top;else if(bottom>menu.scrollTop+menu.clientHeight)menu.scrollTop=bottom-menu.clientHeight;}});
      for(const [i,a]of options.entries()){const b=node('button',a.name);b.type='button';b.className='partner-picker-option';b.id='partner-option-'+gid+'-'+i;b.setAttribute('role','option');if(a.logins)b.append(node('small',a.logins));b.addEventListener('mousedown',e=>e.preventDefault());b.addEventListener('click',()=>choose(a.id));buttons.push(b);menu.append(b);}
      if(!options.length){const text=node('p','没有匹配的代理商');text.className='partner-picker-none';menu.append(text);}
      document.body.append(menu);const height=Math.min(260,Math.max(options.length,1)*48+10);menu.style.maxHeight=height+'px';
      input.setAttribute('aria-expanded','true');input.setAttribute('aria-controls',menu.id);popup={gid,menu,input,height,buttons,choose,move:step=>{if(buttons.length){index=(index+step+buttons.length)%buttons.length;highlight();}},accept:()=>{if(options[index])choose(options[index].id);}};positionPopup();highlight();
    };
    input.addEventListener('focus',()=>{if(!input.disabled)open();});
    input.addEventListener('input',()=>{selected=undefined;groupDrafts.set(gid,{selected,text:input.value,revision:old.revision});open();update();});
    input.addEventListener('blur',()=>{setTimeout(()=>{if(popup?.input===input)closePopup();},140);});
    input.addEventListener('keydown',e=>{if(['ArrowDown','ArrowUp','Enter','Escape'].includes(e.key)){e.preventDefault();if(e.key==='Escape'){closePopup();return;}if(!popup||popup.input!==input)open();if(e.key==='Enter')popup?.accept();else popup?.move(e.key==='ArrowDown'?1:-1);}else if(e.key==='Tab')closePopup();});
    save.addEventListener('click',async()=>{
      if(!active||save.disabled||selected===undefined||lockedGroups.has(gid)||uncertain)return;
      if(old.agency_id&&!window.confirm((selected?'把“'+groupName(gid)+'”从“'+display(old.agency_id)+'”转给“'+display(selected)+'”？没定稿的月份会整月归新代理商':'不再关联“'+groupName(gid)+'”？没定稿的月份会立即去掉这个客户')+'，已生成的月份不变。'))return;
      const target=selected,key=crypto.randomUUID();let refreshed=false;lockedGroups.add(gid);closePopup();update();notice.textContent='正在保存…';
      try{await request('/associations',{group_id:gid,agency_id:target,expected_revision:old.revision},key);if(!active)return;groupDrafts.delete(gid);notice.textContent='已保存';refreshed=!!await load(true);}
      catch(e){if(active){notice.textContent=e.message;if(uncertain)message(e.message);}}
      finally{lockedGroups.delete(gid);if(active){update();if(refreshed)mountPickers();}}
    });
    wrap.append(input,chevron);box.append(wrap,save);host.append(box,notice);update();return input;
  }
  function mountPickers(){const restore=popup?.gid;closePopup();for(const host of document.querySelectorAll('[data-partner-group]')){const input=mountPicker(host);if(restore===host.dataset.partnerGroup&&input&&!input.disabled)input.focus({preventScroll:true});}}
  const ruleHint=()=>{const v=form.elements.method.value,percent=form.elements.percent;percent.disabled=!v;if(!v)percent.value='';percent.placeholder=v?'0–100 的整数':'待定';el('partner-percent-required').hidden=!v;el('partner-rule-hint').textContent=(v==='profit'?'可分金额 = 客户毛利 × 比例，亏损的客户按 0 算。':v==='revenue'?'可分金额 = 客户消费 × 比例。':'暂时不定也可以保存：只显示客户的消费、成本、毛利和毛利率，没有可分金额，以后可以随时来设置。待定期间，所有月份（包括已定稿的）都不显示可分金额；重新设置规则后，原来有金额的已定稿月份恢复显示定稿时的金额。')+(v?'修改只影响还没定稿的月份。':'');};
  function showEditor(a=null){
    if(!active||saving||uncertain||!enabled()||!cache?.can_manage)return;returnFocus=document.activeElement;editor=a;form.reset();el('partner-form-error').hidden=true;el('partner-editor-title').textContent=a?'编辑代理商':'添加代理商';el('partner-save').textContent=a?'保存修改':'保存代理商';
    form.elements.name.value=a?.name||'';form.elements.method.value=['profit','revenue'].includes(a?.method)?a.method:'';form.elements.percent.value=form.elements.method.value&&a.rate_bps!=null?rate(a.rate_bps).slice(0,-1):'';
    // Several logins (older records) are managed one by one in the details.
    const single=!a||!a.logins.includes('、');editsLogin=cache.can_grant&&single;
    el('partner-login-fields').hidden=el('partner-login-hint').hidden=!editsLogin;form.elements.login.value=a&&single?a.logins:'';
    const hasLogin=!!a?.logins;form.elements.password.placeholder=hasLogin?'留空表示不修改':'至少 12 位';el('partner-password-required').hidden=hasLogin;
    el('partner-login-hint').textContent=hasLogin?'改登录账号或密码后，代理商已登录的页面会退出，要用新的登录。代理商自己改过的密码仍然有效。':'代理商用它登录 Finance，不能登录 Monitor。代理商可以自己改密码，这里设置的密码仍然有效。密码保存后不再显示，请先记下来。';
    ruleHint();el('partner-editor').hidden=false;setTimeout(()=>form.elements.name.focus(),0);
  }
  function closeEditor(){if(saving)return;el('partner-editor').hidden=true;form.reset();editor=null;returnFocus?.focus();}
  function showDetail(a){
    const reopened=el('partner-detail').hidden||detail?.id!==a.id;detail=a;if(reopened){returnFocus=document.activeElement;clearSecret();el('partner-account-rows').replaceChildren();groupList=null;el('partner-account-note').textContent='';el('partner-link-note').textContent='';el('partner-link-search').value='';el('partner-link-results').replaceChildren();}const rows=customers(a.id);el('partner-detail-title').textContent=a.name;el('partner-detail-subtitle').textContent=(a.enabled?'':'已停用 · ')+rule(a)+(a.logins?' · 登录账号 '+a.logins:'');
    const total=cache.view?periodFigures(a.id):null,summary=el('partner-detail-summary');syncView();summary.replaceChildren();
    if(total)for(const[label,text,small]of [['消费',periodAmount(total,'revenue_micro')],['成本',periodAmount(total,'cost_micro')],['毛利',periodAmount(total,'profit_micro')],['毛利率',margin(total.profit_micro,total.revenue_micro)],['可分金额',periodShare(total),splitText(total)],['统计时间',cache.view.name]]){const v=node('div');v.append(node('span',label),node('strong',text));if(small)v.append(node('small',small));summary.append(v);}
    else for(const[label,text]of [['消费',amount(figures(a),'revenue_micro')],['成本',amount(figures(a),'cost_micro')],['毛利',amount(figures(a),'profit_micro')],['毛利率',margin(figures(a).profit_micro,figures(a).revenue_micro)],['可分金额',earningsText(a.earnings)],['统计月份',cache.month]]){const v=node('div'),cut=text.indexOf('（');v.append(node('span',label),node('strong',cut<0?text:text.slice(0,cut)));if(cut>=0)v.append(node('small',text.slice(cut+1,-1)));summary.append(v);}
    el('partner-rows-title').textContent=total?'每月金额':'客户金额';el('partner-rows-label').textContent=total?'月份':'客户（分组名）';
    if(total)drawMonths(total);else drawEarnings(rows,null);drawLinks();const stop=el('partner-enabled');stop.hidden=!cache.can_manage;stop.textContent=a.enabled?'停用代理商':'启用代理商';stop.disabled=saving||uncertain;el('partner-detail').hidden=false;if(reopened)el('partner-detail-close').focus();void loadDetail(a);
  }
  const clearSecret=()=>{passwordFor=null;el('partner-account-form').hidden=true;el('partner-account-login').value='';el('partner-account-password').value='';};
  function drawLinks(){
    const own=detail,box=el('partner-link-rows'),can=cache.can_manage;box.replaceChildren();
    const linked=cache.groups.filter(g=>g.agency_id===own.id&&g.directory_epoch===cache.directory_epoch);
    for(const g of linked){const deleted=!cache.customers.some(c=>c.group_id===g.group_id),row=node('span',groupName(g.group_id)+(deleted?'（分组已删除）':''));row.className='partner-link';if(can)row.append(actionButton('移除',()=>{if(window.confirm('不再关联“'+groupName(g.group_id)+'”？没定稿的月份会立即去掉这个客户，已生成的月份不变。'))void link(g.group_id,'');}));box.append(row);}
    if(!linked.length)box.append(node('span','还没有关联客户'));
    el('partner-link-add').hidden=!can||!own.enabled;drawResults();
  }
  function drawResults(){
    const q=el('partner-link-search').value.trim().toLocaleLowerCase(),box=el('partner-link-results');box.replaceChildren();if(!q||!detail||!cache)return;
    if(!groupList){box.append(node('p','正在读取分组…'));return;}
    const found=groupList.filter(g=>String(g.name).toLocaleLowerCase().includes(q)&&binding(g.id).agency_id!==detail.id);
    for(const g of found.slice(0,20)){const row=node('div'),owner=binding(g.id).agency_id;row.className='partner-link-result';row.append(node('span',g.name));
      if(owner)row.append(node('small','已关联 '+(cache.agencies.find(a=>a.id===owner)?.name||'其他代理商')));else row.append(actionButton('添加',()=>link(String(g.id),detail.id)));box.append(row);}
    if(!found.length)box.append(node('p','没有匹配的分组'));else if(found.length>20)box.append(node('p','还有 '+(found.length-20)+' 个，请输入更完整的名字'));
  }
  async function loadGroups(){
    if(groupList||!detail)return;const own=detail;
    try{const v=await request('/usage/groups',undefined,undefined,'');if(!active||detail?.id!==own.id)return;if(!Array.isArray(v.groups))throw Error('分组数据格式异常，请刷新');groupList=v.groups;drawResults();}
    catch(e){if(active&&detail?.id===own.id){el('partner-link-results').replaceChildren();el('partner-link-note').textContent=e.message;}}
  }
  async function link(gid,target){
    const own=detail,note=el('partner-link-note');if(!own||saving||uncertain||lockedGroups.has(gid))return;
    lockedGroups.add(gid);lockDetail(true);note.textContent='正在保存…';
    try{await request('/associations',{group_id:gid,agency_id:target,expected_revision:binding(gid).revision},crypto.randomUUID());groupDrafts.delete(gid);if(target)el('partner-link-search').value='';lockDetail(false);if(active){await load(true);if(detail?.id===own.id)note.textContent=target?'已关联，没定稿的月份会整月计入这位代理商':'已移除';}}
    catch(e){lockDetail(false);if(active&&detail?.id===own.id)note.textContent=e.message;}
    finally{lockedGroups.delete(gid);}
  }
  function drawMonths(v){
    const body=el('partner-detail-rows');body.replaceChildren();
    for(const id of ['partner-recalculate','partner-pause','partner-events'])el(id).hidden=true;
    const line=(first,cells)=>{const tr=node('tr'),td=node('td');td.append(first);tr.append(td);for(const[label,text,small]of cells){const cell=node('td',text);cell.className='right num';cell.dataset.label=label;if(small){const n=node('small',small);n.className='partner-cell-note';cell.append(n);}tr.append(cell);}body.append(tr);return tr;};
    const cells=(row,share,small)=>[['消费',amount(row,'revenue_micro')],['成本',amount(row,'cost_micro')],['毛利',amount(row,'profit_micro')],['毛利率',margin(row.profit_micro,row.revenue_micro)],['可分金额',share,small]];
    for(const row of v.rows){
      const open=actionButton(row.month,()=>setView('month',row.month)),counted=hasEarnings(row);open.title='查看这个月的客户明细';
      const notes=[row.state==='provisional'&&'未定稿',row.state==='paused'&&'Finance 已暂停显示',row.pending&&row.pending!==row.customers&&'另 '+row.pending+' 家待确认'].filter(Boolean).join('，');
      const tr=line(open,counted?cells(row,!row.method?'待定':row.customers&&row.pending===row.customers?'待确认':fen(row.estimate_fen),notes):[...['消费','成本','毛利','毛利率'].map(k=>[k,'—']),['可分金额',row.state==='not_generated'?'未生成':'还没有金额','未计入合计']]);
      if(counted){const small=node('small',rule(row));small.className='partner-cell-note';tr.children[0].append(small);}
    }
    if(v.counted.length>1)line(node('span','合计'),cells(v,periodShare(v))).className='partner-total-row';
    el('partner-earnings-note').textContent=!v.counted.length?'这段时间还没有金额。':(v.ruled.length?'可分金额是各月直接相加。':'')+(v.open.length?someMonths(v.open)+' 分配规则待定，没有可分金额。':'')+(v.hasRunning&&v.hasFixed?splitText(v)+'，未定稿部分会变化。':v.hasRunning?'都还没定稿，金额会变化。':'')+(v.missing.length?'缺 '+v.missing.join('、')+'，没有计入合计；如需补上，请点月份进去生成。':'')+(v.paused.length?v.paused.join('、')+' 在 Finance 已暂停显示，所以代理商看到的合计会少这部分。':'')+(v.pending.length?v.pending.join('、')+' 有客户待确认，未计入可分金额。':'')+'点月份可以看客户明细。';
  }
  function drawEarnings(rows,v){
    const body=el('partner-detail-rows');body.replaceChildren();const open=v?.state==='provisional',items=v&&(open||Number(v.version)>0)?v.items:rows;
    for(const row of items){const tr=node('tr');tr.append(node('td',row.name+(row.counted_elsewhere?'（本月已计入其他代理商）':'')));const shown=!!v&&(open||Number(v.version)>0),missing=!shown?'—':v.method?'待确认':'待定';for(const [label,text]of row.counted_elsewhere?['消费','成本','毛利','毛利率','可分金额'].map(v=>[v,'—']):[['消费',money(row.revenue_micro)],['成本',row.cost_micro==null?(shown?'待确认':'—'):money(row.cost_micro)],['毛利',row.profit_micro==null?(shown?'待确认':'—'):money(row.profit_micro)],['毛利率',margin(row.profit_micro,row.revenue_micro)],['可分金额',row.estimate_fen==null?missing:fen(row.estimate_fen)]]){const td=node('td',text);td.className='right num';td.dataset.label=label;tr.append(td);}body.append(tr);}
    if(!items.length){const tr=node('tr'),td=node('td','暂未关联客户，请在下面搜索分组名添加');td.colSpan=6;td.className='partner-empty';tr.append(td);body.append(tr);}
    if(items.length>1){const total=v&&hasEarnings(v)?v:figures(detail),tr=node('tr');tr.className='partner-total-row';tr.append(node('td','合计'));for(const[label,text]of [['消费',amount(total,'revenue_micro')],['成本',amount(total,'cost_micro')],['毛利',amount(total,'profit_micro')],['毛利率',margin(total.profit_micro,total.revenue_micro)],['可分金额',hasEarnings(v)?(!v.method?'待定':v.pending===v.customers?'待确认':fen(v.estimate_fen)):'—']]){const td=node('td',text);td.className='right num';td.dataset.label=label;tr.append(td);}body.append(tr);}
    const generated=!!v&&Number(v.version)>0,redo=el('partner-recalculate'),pause=el('partner-pause');
    redo.hidden=!v||!cache.can_manage||!detail.enabled||v.latest_sequence==='0';redo.textContent=generated?'重新计算本月':'生成本月金额';redo.disabled=pause.disabled=saving||uncertain;
    pause.hidden=!generated||!cache.can_manage;pause.textContent=v?.state==='paused'?'恢复显示':'暂停显示';
    el('partner-events').hidden=!v?.events?.length;const list=el('partner-event-rows');list.replaceChildren();for(const e of v?.events||[])list.append(node('li',stamp(e.at)+' · '+e.reason));
    el('partner-earnings-note').textContent=!v?'正在读取本月金额…':open?'本月还没定稿，Finance 正在显示截至 '+stamp(v.recorded_at)+' 的金额，会自动更新；定稿后自动换成正式金额。'+(v.method?'按 '+rule(v)+' 计算。':'分配规则待定，只显示消费、成本、毛利和毛利率。')+(v.pending?'有 '+v.pending+' 家待确认，未计入合计。':'')+(v.problem?automaticText[v.problem]||automaticText.RETRYING:''):!generated&&!detail.enabled?'代理商已停用，不再产生新的分成；以前的月份保留。':!generated?(v.latest_sequence==='0'?'本月还没定稿，也还没有可显示的金额；有数据后会自动出现。':'对账已定稿，但本月还没有给这位代理商生成金额。'+(v.problem?automaticText[v.problem]||automaticText.RETRYING:'后来才关联的旧月份不会自动生成，需要时点“生成本月金额”。')):(v.state==='paused'?'Finance 已暂停显示本月。':'Finance 正在显示本月。')+(v.method?'按 '+rule(v)+' 计算，第 ':(detail.method?'本月':'当前')+'分配规则待定，没有可分金额'+(detail.method?'；现在已设置分配规则，要给本月计算可分金额，请点“重新计算本月”':'')+'。第 ')+v.version+' 版，对账定稿第 '+v.close_sequence+' 版。'+(v.pending?'有 '+v.pending+' 家待确认，未计入合计（成本还没确认、客户有订阅消费，或本月是净退款）。':'')+(v.problem?automaticText[v.problem]||automaticText.RETRYING:'');
  }
  async function loadDetail(a){
    const selected=cache.month,current=()=>active&&detail===a&&cache?.month===selected;detailEarnings=null;
    if(!cache.view)try{const v=await request('/agencies/'+a.id+'/earnings?month='+selected);if(!current())return;if(v.month!==selected||!Array.isArray(v.items)||!Array.isArray(v.events))throw Error('收益数据格式异常，请刷新');detailEarnings=v;drawEarnings(customers(a.id),v);}catch(e){if(current())el('partner-earnings-note').textContent=e.message;}
    el('partner-accounts').hidden=!cache?.can_grant;if(!current()||!cache.can_grant)return;
    try{const v=await request('/agencies/'+a.id+'/accounts?limit=100',undefined,undefined,'/api/referral/v1');if(!current())return;const box=el('partner-account-rows');box.replaceChildren();
      for(const account of v.items){const row=node('div'),ops=node('div'),info=node('div'),at=Number(account.last_login_at);row.className='partner-account';ops.className='partner-row-actions';
        const used=account.last_login_original?'初始密码':'代理商自己的密码',facts=node('small',(account.own_password?'代理商已改过密码':'代理商还没改过密码')+' · '+(at?'最近登录 '+stamp(at)+'，用的是'+used:'还没登录过'));facts.className='partner-cell-note';
        info.append(node('span',account.login+' · '+(!account.enabled?'已停用':account.activated?'正常':'还没有密码')),facts);row.append(info);
        ops.append(actionButton('修改初始密码',()=>{passwordFor=account;el('partner-account-form').hidden=false;el('partner-account-login').value=account.login;el('partner-account-login').disabled=true;el('partner-account-password-label').textContent='新的初始密码';el('partner-account-save').textContent='保存密码';el('partner-account-password').focus();}));
        if(account.own_password&&account.original_password)ops.append(actionButton('清除代理商自改密码',()=>{if(window.confirm('清除“'+account.login+'”自己改的密码？之后只能用初始密码登录。'))void accountAction('/accounts/'+account.id+'/password',{password:'',clear_own:'true',expected_credential_revision:account.credential_revision});}));
        ops.append(actionButton(account.enabled?'停用账号':'启用账号',()=>(!account.enabled||window.confirm('停用“'+a.name+'”的登录账号“'+account.login+'”？会立即退出，之后可以重新启用。'))&&void accountAction('/accounts/'+account.id+'/'+(account.enabled?'disable':'enable'),{reason:account.enabled?'停用 Finance 账号':'启用 Finance 账号',expected_credential_revision:account.credential_revision},'/api/referral/v1')));row.append(ops);box.append(row);}
      if(!v.items.length){box.append(node('p','还没有账号'));if(a.enabled){el('partner-account-form').hidden=false;el('partner-account-login').disabled=saving;el('partner-account-password-label').textContent='初始密码';el('partner-account-save').textContent='开通账号';}}
    }catch(e){if(current()){el('partner-account-rows').replaceChildren();el('partner-account-note').textContent='登录账号读取失败：'+e.message;}}
  }
  const lockDetail=v=>{saving=v;for(const b of el('partner-detail').querySelectorAll('button'))if(!['partner-detail-close','partner-detail-done'].includes(b.id))b.disabled=v||uncertain;for(const id of ['partner-link-search','partner-account-login','partner-account-password',...viewControls.map(v=>v[1])])el(id).disabled=v||uncertain;};
  async function accountAction(path,body,base='/api/referral/v1/management'){
    const own=detail,note=el('partner-account-note');if(!own||saving||uncertain)return;
    lockDetail(true);note.textContent='正在处理…';
    try{await request(path,body,crypto.randomUUID(),base);lockDetail(false);if(!active||detail!==own)return;clearSecret();note.textContent='已保存';await load(true);}
    catch(e){lockDetail(false);if(active&&detail===own){el('partner-account-login').disabled=!!passwordFor||uncertain;note.textContent=e.message;}}
  }
  function saveAccount(){
    if(!detail)return;const login=el('partner-account-login').value.trim(),password=el('partner-account-password').value,problem=credentialProblem(login,password);
    if(problem){el('partner-account-note').textContent=problem;return;}
    if(passwordFor)void accountAction('/accounts/'+passwordFor.id+'/password',{password,clear_own:'false',expected_credential_revision:passwordFor.credential_revision});
    else void accountAction('/agencies/'+detail.id+'/accounts',{login,password,expected_agency_revision:detail.agency_revision});
  }
  async function toggleAgency(){
    const own=detail;if(!own||saving||uncertain)return;
    if(own.enabled&&!window.confirm('停用“'+own.name+'”？代理商会立即退出且不能再登录 Finance，也不再产生新的分成；以前的月份和客户关联保留，之后可以重新启用。'))return;
    lockDetail(true);el('partner-earnings-note').textContent='正在处理…';
    try{await request('/agencies/'+own.id+'/enabled',{enabled:String(!own.enabled),expected_agency_revision:own.agency_revision},crypto.randomUUID());lockDetail(false);if(active)await load(true);}
    catch(e){lockDetail(false);if(active&&detail===own)el('partner-earnings-note').textContent=e.message;}
  }
  async function earningsAction(action){
    const own=detail,v=detailEarnings;if(!own||!v||saving||uncertain)return;
    if(action==='recalculate'&&!(Number(v.version)>0)&&!window.confirm((own.method?'按当前比例 '+rate(own.rate_bps):'当前分配规则待定，生成后没有可分金额。按消费、成本')+' 和现在关联的 '+customers(own.id).length+' 家客户，生成“'+own.name+'” '+v.month+' 的金额？生成后 Finance 会直接显示。'))return;
    if(action==='recalculate'&&Number(v.version)>0&&!window.confirm('用当前的比例、客户关联和客户名重新计算 '+v.month+'？'+(v.state==='paused'?'本月仍保持暂停显示':'Finance 会直接显示新结果')+'，旧版本保留。'+(!own.method?'当前分配规则待定，重新计算后本月没有可分金额。':'')))return;
    lockDetail(true);el('partner-earnings-note').textContent='正在处理…';
    try{await request('/agencies/'+own.id+'/earnings/'+action,action==='recalculate'?{month:v.month,expected_version:v.version}:{month:v.month},crypto.randomUUID());lockDetail(false);if(active)await load(true);}
    catch(e){lockDetail(false);if(active&&detail===own){drawEarnings(customers(own.id),v);el('partner-earnings-note').textContent=e.message;}}
  }
  function closeDetail(){el('partner-detail').hidden=true;detail=null;detailEarnings=null;clearSecret();}
  form.addEventListener('submit',async event=>{
    event.preventDefault();if(!active||saving||uncertain||el('partner-editor').hidden||!enabled())return;
    const f=form.elements,name=f.name.value.trim(),percent=f.percent.value.trim();
    const error=el('partner-form-error');error.hidden=true;
    const ruled=['profit','revenue'].includes(f.method.value);
    if(!name){error.textContent='请填写代理商名字';error.hidden=false;return;}
    if(ruled&&! /^(?:0|[1-9]\d?|100)$/.test(percent)){error.textContent='请填写分账比例，只能是 0–100 的整数；还没定的话，分账方式选“暂不设置（待定）”';error.hidden=false;return;}
    const login=editsLogin?f.login.value.trim():'',password=editsLogin?f.password.value:'',keeps=!!editor?.logins&&!password,problem=editsLogin&&(!editor||editor.logins||login||password)?credentialProblem(login,keeps?null:password):'';
    if(problem){error.textContent=problem;error.hidden=false;return;}
    const own=editor,key=crypto.randomUUID();saving=true;for(const input of form.querySelectorAll('input,select,button'))input.disabled=true;el('partner-editor-close').disabled=true;el('partner-editor-cancel').disabled=true;
    try{const saved=await request('/agencies',{id:own?.id||'',name,newapi_account:own?.newapi_account||'',method:ruled?f.method.value:'',rate_bps:ruled?String(Number(percent)*100):'0',expected_revision:own?.revision||'0',login,expected_login_state:own?.login_state||'',password},key);if(!active)return;saving=false;closeEditor();await load(true);const created=!own&&cache?.agencies.find(a=>a.id===saved.resource_id);if(created)showDetail(created);}
    catch(e){if(active){error.textContent=e.message;error.hidden=false;}}
    finally{saving=false;if(active){for(const input of form.querySelectorAll('input,select,button'))input.disabled=uncertain;if(!uncertain)ruleHint();el('partner-editor-close').disabled=false;el('partner-editor-cancel').disabled=false;draw();}}
  });
  const credentialProblem=(login,password)=>{
    if(!/^[a-z0-9][a-z0-9._-]{2,63}$/i.test(login))return '登录账号要 3–64 位，只能用字母、数字、点、横线和下划线，并以字母或数字开头';
    if(password===null)return '';const size=new TextEncoder().encode(password).length;return size<12||size>1024?'登录密码至少 12 位':'';
  };
  form.elements.method.addEventListener('change',ruleHint);
  el('partner-add').addEventListener('click',()=>showEditor());el('partner-editor-close').addEventListener('click',closeEditor);el('partner-editor-cancel').addEventListener('click',closeEditor);
  el('partner-recalculate').addEventListener('click',()=>earningsAction('recalculate'));el('partner-pause').addEventListener('click',()=>earningsAction(detailEarnings?.state==='paused'?'resume':'pause'));
  el('partner-account-save').addEventListener('click',saveAccount);el('partner-enabled').addEventListener('click',()=>void toggleAgency());el('partner-link-search').addEventListener('input',()=>{drawResults();void loadGroups();});
  el('partner-detail-close').addEventListener('click',closeDetail);el('partner-detail-done').addEventListener('click',closeDetail);
  el('partner-search').addEventListener('input',draw);el('partner-refresh').addEventListener('click',()=>load(true));
  // Inside the details the window stays open; its old amounts cannot be acted on
  // while the new period is being read.
  function setView(by,value,keep=true){
    const valid=v=>/^\d{4}-(0[1-9]|1[0-2])$/.test(v);
    if(saving||uncertain||by==='month'&&value!==undefined&&!valid(value)){syncView();return;}
    if(by!=='month'&&!valid(month()))el('partner-month').value=thisMonth;
    el('partner-unit').value=by;if(value!==undefined)el(by==='month'?'partner-month':'partner-period').value=value;syncView();sequence++;
    if(keep&&detail){detailEarnings=null;el('partner-recalculate').disabled=el('partner-pause').disabled=true;el('partner-earnings-note').textContent='正在读取…';}
    else{cache=null;closeDetail();}
    void load(true);
  }
  for(const id of ['partner-unit','partner-month','partner-period'])el(id).addEventListener('change',()=>setView(unit(),undefined,false));
  el('partner-detail-unit').addEventListener('change',()=>setView(el('partner-detail-unit').value));
  el('partner-detail-month').addEventListener('change',()=>setView('month',el('partner-detail-month').value));
  el('partner-detail-range').addEventListener('change',()=>setView(unit(),el('partner-detail-range').value));
  syncView();
  document.addEventListener('keydown',e=>{
    const modal=!el('partner-editor').hidden?el('partner-editor'):!el('partner-detail').hidden?el('partner-detail'):null;if(!modal)return;
    if(e.key==='Escape'){e.preventDefault();if(modal===el('partner-editor'))closeEditor();else closeDetail();}
    if(e.key==='Tab'){const list=[...modal.querySelectorAll('button,input,select')].filter(n=>!n.disabled&&!n.hidden);if(!list.length)return;const first=list[0],last=list[list.length-1];if(e.shiftKey&&document.activeElement===first){e.preventDefault();last.focus();}else if(!e.shiftKey&&document.activeElement===last){e.preventDefault();first.focus();}}
  });
  window.addEventListener('resize',positionPopup);window.addEventListener('scroll',e=>{if(popup&&!popup.menu.contains(e.target))positionPopup();},true);
  window.MonitorAgency={activate:()=>load(true),deactivate:()=>{closePopup();closeDetail();if(!saving)closeEditor();},groupCell:id=>'<div data-partner-group="'+String(id)+'"></div>',mount:()=>{if(!enabled())return;if(cache)mountPickers();else void load();},refresh:()=>load(true)};
  window.addEventListener('pagehide',()=>{active=false;sequence++;cache=null;groupDrafts.clear();closePopup();el('partner-rows').replaceChildren();el('partner-detail-rows').replaceChildren();form.reset();el('partner-editor').hidden=true;el('partner-detail').hidden=true;clearSecret();});
  window.addEventListener('pageshow',e=>{if(e.persisted)window.location.reload();});
})();
