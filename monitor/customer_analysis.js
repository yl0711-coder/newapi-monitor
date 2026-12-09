'use strict';
// Incremental administrative UI. No mock data, polling, remote collection,
// configuration writes, financial calculation or changes to old page state.
(() => {
  const state={active:false,groups:[],users:[],report:null,controller:null,seq:0,chart:null,scroll:0,metric:'money',selected:0,focus:null,bundle:null,savedBaseline:'previous'};
  let panels;
  const $=id=>document.getElementById(id),esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const cstDay=off=>new Date(Date.now()+28800000-(off||0)*86400000).toISOString().slice(0,10);
  const stamp=t=>new Date((t+28800)*1000).toISOString().slice(0,16).replace('T',' ');
  const compact=n=>Number(n).toLocaleString('en-US',{notation:Math.abs(n)>=1e6?'compact':'standard',maximumFractionDigits:2});
  const money=n=>(n<0?'-':'')+'¥'+Math.abs(n).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
  const amount=t=>t.consume_quota-t.refund_quota;
  const names={money:'消费金额',requests:'用量请求数',tokens:'Tokens',rpm:'平均 RPM',tpm:'平均 TPM'};
  function metric(v,w){return window.customerAnalysisDisplay.metric(v,w,state.metric);}
  const fmt=v=>v==null?'未取得':state.metric==='money'?money(v):compact(v);
  function change(v){return v===null?'—':(v>0?'↑ +':v<0?'↓ ':'')+v.toFixed(1)+'%';}
  async function getJSON(url,signal){const r=await fetch(url,{credentials:'same-origin',headers:{Accept:'application/json'},signal});let data;try{data=await r.json();}catch{throw new Error('接口暂未返回有效数据，请稍后重试');}if(!r.ok){const e=new Error(r.status===401?'登录已失效，请重新登录':data.error||'查询暂不可用');e.status=r.status;e.code=data.code||'';e.suggested=data.suggested_date||'';e.retryAfter=Number(r.headers?.get?.('Retry-After'))||0;throw e;}return data;}
  function install(){
    if(!$('tab-usage')||$('usageAnalysisView'))return;
    const root=document.createElement('section');root.id='usageAnalysisView';root.hidden=true;
    root.innerHTML='<div class="ca-breadcrumb"><button type="button" class="g-link" id="caBack">← 用户用量</button><span>/</span><span>客户分析</span></div><div class="ca-page-head"><div><h2>客户用量分析</h2><p class="ca-subtitle" id="caContext">对比客户使用变化，了解每天的忙闲时段。</p></div><button type="button" class="btn" id="caAllCustomers">全部客户对比</button></div>'+
      '<div class="ca-filter-bar"><label class="ca-field">客户<select class="uinput" id="caGroup" aria-label="客户"></select></label><label class="ca-field">账号范围<select class="uinput" id="caUser" aria-label="账号"></select></label><label class="ca-field">查看日期<input class="uinput" type="date" id="caDate"></label><label class="ca-field">对比基准<span class="ca-baseline"><select class="uinput" id="caBaseline"><option value="previous">前一天同时段</option><option value="week">上周同一天同时段</option><option value="workday">上一个工作日同时段</option><option value="date">指定日期同时段</option></select><input class="uinput" type="date" id="caBaselineDate" aria-label="对照日期" hidden></span></label><button type="button" class="btn ca-apply" id="caApply">更新分析</button></div>'+
      '<p id="caScopeNotice" class="ca-note" hidden></p><div id="caStatus" class="ca-status" role="status" aria-live="polite"></div><div id="caResults" hidden><div class="ca-heading ca-scope-head"><p id="caScopeRange" class="ca-note"></p><button type="button" class="g-link" id="caResetFocus" hidden>返回完整范围</button></div><div class="ca-summary" id="caSummary"></div><p id="caInsight" class="ca-note"></p><p id="caActivity" class="ca-note"></p>'+
      '<div class="card"><div class="card-header ca-section-head"><div><h3>用量趋势</h3><p>暖色为所选时段，灰色为对照时段</p></div><div class="ca-chart-controls"><label class="ca-field">时间粒度<select class="uinput" id="caGrain"><option value="minute">1 分钟</option><option value="5minute">5 分钟</option><option value="15minute">15 分钟</option><option value="hour" selected>小时</option><option value="day">日</option><option value="week">连续七天</option><option value="month">月度同进度</option></select></label><label class="ca-field" id="caHourField" hidden>查看小时<select class="uinput" id="caHour"></select></label><label class="ca-field">查看指标<select class="uinput" id="caMetric"><option value="money">消费金额</option><option value="requests">用量请求数</option><option value="tokens">Tokens</option><option value="rpm">平均 RPM</option><option value="tpm">平均 TPM</option></select></label></div></div><p id="caRange" class="ca-note"></p><div id="caChart" class="ca-chart"></div><p id="caCoverage" class="ca-note"></p><details class="ca-data"><summary>查看时段明细</summary><button type="button" class="g-link" id="caTrendExport">导出 CSV</button><div class="ca-table-scroll"><table><thead id="caTableHead"><tr><th>时段</th><th class="ca-right">消费金额</th><th class="ca-right">对照消费</th><th class="ca-right">变化</th><th class="ca-right">用量请求</th><th class="ca-right">Tokens</th><th class="ca-right">平均 RPM</th><th class="ca-right">平均 TPM</th></tr></thead><tbody id="caRows"></tbody></table></div></details></div>'+
      '<details class="ca-method"><summary>数据口径与说明</summary><p class="ca-note">人民币展示，无汇率换算。消费不是毛利；本期不提供毛利。请求数为用量记录，不是包含上游重试的所有尝试。历史缺口不补零，分钟峰值不能由较大时间桶的平均值代替。</p></details></div>';
    $('tab-usage').appendChild(root);
    panels=window.createCustomerAnalysisPanels({$,esc,stamp,money,compact,state,names,onCustomer:gid=>{$('caGroup').value=String(gid);populateUsers();query();},onDay:date=>{$('caDate').value=date;$('caGrain').value='hour';$('caHourField').hidden=true;query();},onHour:ts=>{$('caDate').value=new Date((ts+28800)*1000).toISOString().slice(0,10);$('caGrain').value='minute';$('caHour').value=String(Math.floor((ts+28800)/3600)%24);$('caHourField').hidden=false;query();},onPeriod:()=>query()});panels.install();
    $('caTrendExport').onclick=exportTrend;
    $('caDays').value='7';$('caBreakSort').value='decrease';$('caBreakMetric').value='requests';
    $('caDate').value=window.MONITOR_CUSTOMER_ANALYSIS_PREVIEW?.date||cstDay();$('caDate').max=cstDay();$('caDate').min=cstDay(365);
    $('caHour').innerHTML=Array.from({length:24},(_,i)=>'<option value="'+i+'">'+String(i).padStart(2,'0')+':00</option>').join('');
    $('caResetFocus').onclick=()=>query();$('caDays').onchange=()=>panels.renderDaily();
    $('caBack').onclick=()=>close(true);$('caApply').onclick=()=>query(true);
    $('caAllCustomers').onclick=()=>{$('caScopeNotice').hidden=true;$('caGroup').value='';populateUsers();query();};
    $('caGroup').onchange=()=>{$('caScopeNotice').hidden=true;populateUsers();query();};$('caUser').onchange=()=>{$('caScopeNotice').hidden=true;query();};$('caDate').onchange=()=>query();$('caBaseline').onchange=()=>{syncBaselineDate();query();};$('caBaselineDate').onchange=()=>query();
    $('caGrain').onchange=()=>{$('caHourField').hidden=$('caGrain').value!=='minute';query();};$('caHour').onchange=()=>query();
    $('caMetric').onchange=()=>{state.metric=$('caMetric').value;render();};
    $('caRows').onclick=e=>{const b=e.target.closest('[data-ca-point]');if(!b)return;state.focus=Number(b.dataset.caPoint);query(false,true);};
    $('usageAnalysisEntry').onclick=()=>open(false);$('usageDetailAnalysisEntry').onclick=()=>open(true);
  }
  function populateUsers(uid=''){
    const gid=$('caGroup').value;
    $('caUser').innerHTML='<option value="">客户全部账号</option>'+state.users.filter(u=>String(u.group_id)===gid).map(u=>'<option value="'+Number(u.user_id)+'">'+esc(u.username||'#'+u.user_id)+'</option>').join('');
    if([...$('caUser').options].some(o=>o.value===String(uid)))$('caUser').value=String(uid);
  }
  async function open(fromDetail){
    install();state.scroll=window.scrollY;state.active=true;state.report=null;state.bundle=null;state.focus=null;$('caScopeNotice').hidden=true;$('caResults').hidden=true;$('caOverview').hidden=true;panels.dispose();$('tab-usage').classList.add('ca-active');$('usageAnalysisView').hidden=false;$('caStatus').textContent='正在读取可用客户名单…';
    const seq=++state.seq;if(state.controller)state.controller.abort();const controller=new AbortController();state.controller=controller;
    try{
      const [g,u]=await Promise.all([getJSON('/usage/groups',controller.signal),getJSON('/usage/users',controller.signal)]);
      if(!state.active||seq!==state.seq)return;
      state.groups=g.groups||[];state.users=u.users||[];
      const ids=[...new Set(state.users.map(x=>Number(x.group_id||0)))];
      $('caGroup').innerHTML='<option value="">全部客户对比</option>'+ids.map(id=>'<option value="'+id+'">'+esc(state.groups.find(x=>Number(x.id)===id)?.name||(id===0?'未分组账号':'客户 #'+id))+'</option>').join('');
      let gid=typeof usageFilterGid!=='undefined'&&usageFilterGid!==null?String(usageFilterGid):'',uid='';
      if(fromDetail&&typeof usageDetail!=='undefined'&&usageDetail){if(usageDetail.type==='group')gid=String(usageDetail.id);else{uid=String(usageDetail.type==='token'?usageDetail.uid:usageDetail.id);const row=state.users.find(x=>String(x.user_id)===uid);if(row)gid=String(row.group_id||0);}}
      $('caGroup').value=ids.some(x=>String(x)===gid)?gid:'';populateUsers(uid);
      if(fromDetail&&typeof usageDetail!=='undefined'&&usageDetail?.type==='token'){$('caScopeNotice').hidden=false;$('caScopeNotice').textContent='范围提示：本功能只支持客户或账号分析，现查看该账号全部令牌，不是原来选中的单个令牌。';}
      $('caStatus').textContent='日期、筛选和返回不会改动原用户用量页面。';
      window.scrollTo({top:0,behavior:'instant'});await query();
    }catch(e){if(e.name!=='AbortError'&&seq===state.seq)$('caStatus').textContent=e.message;}
  }
  function close(scroll){state.active=false;state.seq++;if(state.controller)state.controller.abort();if(state.chart){state.chart.dispose();state.chart=null;}panels.dispose();$('usageAnalysisView').setAttribute('aria-busy','false');$('usageAnalysisView').hidden=true;$('tab-usage').classList.remove('ca-active');if(scroll)window.scrollTo({top:state.scroll,behavior:'instant'});}
  // Right after midnight today has no sealed hour: fall back to the suggested
  // previous day once. A 409 means the summary was republished mid-read; one
  // automatic re-read is enough, a second conflict is shown to the user.
  async function load(url,signal){
    try{return await getJSON(url,signal);}
    catch(e){
      if(e.code==='today_not_ready'&&e.suggested&&$('caDate').value!==e.suggested){$('caDate').value=e.suggested;const [path,qs]=url.split('?'),q=new URLSearchParams(qs||'');q.set('date',e.suggested);const data=await getJSON(path+'?'+q,signal);data.__fallbackNote='今天还没有已完成的小时汇总，已改为查看 '+e.suggested+'。';return data;}
      if(e.status===409)return await getJSON(url,signal);
      // Busy (shared read budget full): wait the server's hint once, then retry.
      if(e.status===503&&!e.code&&e.retryAfter>0&&e.retryAfter<=5){await new Promise((ok,no)=>{const t=setTimeout(ok,e.retryAfter*1000);signal?.addEventListener('abort',()=>{clearTimeout(t);no(new DOMException('Aborted','AbortError'));},{once:true});});return await getJSON(url,signal);}
      throw e;
    }
  }
  async function query(fresh=false,keepFocus=false){
    if(!state.active)return;if(state.controller)state.controller.abort();const seq=++state.seq;const controller=new AbortController();state.controller=controller;
    state.report=null;state.bundle=null;if(!keepFocus)state.focus=null;$('caResults').hidden=true;
    if(state.chart){state.chart.dispose();state.chart=null;}panels.dispose();syncBaseline();
    const gid=$('caGroup').value;
    $('caOverview').hidden=true;
    const group=state.groups.find(g=>String(g.id)===gid),user=state.users.find(u=>String(u.user_id)===$('caUser').value);
    $('caContext').textContent=gid===''?'先看哪些客户用量有变化，再进入客户查看详细趋势。':(group?.name||(gid==='0'?'未分组账号':'客户 #'+gid))+' · '+(user?.username||'客户全部账号')+' · 相同时段对比';
    const p=new URLSearchParams({group_id:gid,date:$('caDate').value,grain:$('caGrain').value,baseline:baselineParam(),hour:$('caHour').value});
    if(state.focus!==null)p.set('point',String(state.focus));
    if(gid==='')p.set('period',$('caOverviewPeriod')?.value||'day');
    if($('caUser').value)p.set('user_id',$('caUser').value);if(fresh)p.set('refresh','1');
    $('caStatus').textContent='正在读取本地汇总…';$('usageAnalysisView').setAttribute('aria-busy','true');
    try{
      if(gid===''){
        const data=await load('/usage/analysis/overview?'+p,controller.signal);if(!state.active||seq!==state.seq)return;panels.setOverview(data);$('caStatus').textContent=(data.__fallbackNote||'')+'同一时段批量汇总 · '+data.rows.length+' 家客户 · 数据水位 '+stamp(data.through)+'（北京）';return;
      }
      panels.clearDetails();
      p.set('part','core');
      const data=await load('/usage/analysis/details?'+p,controller.signal);
      if(!state.active||seq!==state.seq)return;
      data.__extra='pending';
      state.bundle=data;state.report=data.report;state.selected=state.focus??Math.max(0,data.report.points.length-1);
      $('caStatus').textContent=(data.__fallbackNote||'')+'本地汇总 · '+data.members.length+' 个账号 · 数据水位 '+stamp(data.report.plan.through)+'（北京） · 同版结果 '+data.version.slice(0,8);
      $('caResults').hidden=false;render();panels.setDetails(data);
      await loadExtra(p,seq,controller);
    }
    catch(e){if(e.name!=='AbortError'&&seq===state.seq)$('caStatus').textContent=e.message;}
    finally{if(seq===state.seq)$('usageAnalysisView').setAttribute('aria-busy','false');}
  }
  // "date" asks for one explicit earlier day; default to the day before the
  // viewed date, the server rejects a day that is not earlier.
  // Second request for the slow panels (7-day heat map, request quality).
  // A newer query aborts it through the shared controller.
  async function loadExtra(p,seq,controller){
    // The core read may have fallen back to the suggested previous day.
    p.set('part','extra');p.set('date',$('caDate').value);
    try{const extra=await load('/usage/analysis/details?'+p,controller.signal);if(state.active&&seq===state.seq)panels.setExtra(extra);}
    catch(e){if(e.name!=='AbortError'&&state.active&&seq===state.seq)panels.extraError(e.message);}
  }
  function syncBaselineDate(){
    const el=$('caBaselineDate'),on=!$('caBaseline').disabled&&$('caBaseline').value==='date';el.hidden=!on;
    if(on&&!el.value){const d=new Date($('caDate').value+'T00:00:00+08:00');d.setUTCDate(d.getUTCDate()-1);el.value=new Date(d.getTime()+8*3600e3).toISOString().slice(0,10);}
    el.max=$('caDate').value;
  }
  function baselineParam(){const el=$('caBaseline');if(el.disabled)return 'previous';return el.value==='date'?'date:'+$('caBaselineDate').value:el.value||'previous';}
  function syncBaseline(){
    const macro=$('caGroup').value!==''&&['week','month'].includes($('caGrain').value),el=$('caBaseline');
    if(macro){
      if(!el.disabled)state.savedBaseline=el.value||'previous';
      const week=$('caGrain').value==='week';el.innerHTML='<option value="'+(week?'previous_7_days':'previous_month_same_progress')+'">'+(week?'前一段连续七天':'上月同进度')+'</option>';el.value=week?'previous_7_days':'previous_month_same_progress';el.disabled=true;
    }else{
      const value=el.disabled?state.savedBaseline:(el.value||'previous');
      el.innerHTML='<option value="previous">前一天同时段</option><option value="week">上周同一天同时段</option><option value="workday">上一个工作日同时段</option><option value="date">指定日期同时段</option>';el.value=value;el.disabled=false;
    }
    syncBaselineDate();
  }
  function renderSummary(){
    const p=state.bundle?.focus;if(!p)return;
    const a=p.current,b=p.baseline_value,t=a.totals,minutes=(p.current_window.to-p.current_window.from)/60,D=window.customerAnalysisDisplay;
    $('caScopeRange').textContent='统计范围 '+D.range(p.current_window)+'；对照 '+D.range(p.baseline_window)+'（北京）';
    $('caScopeRange').title='起始时间包含、结束时间不含。本期 '+stamp(p.current_window.from)+' → '+stamp(p.current_window.to)+'；对照 '+stamp(p.baseline_window.from)+' → '+stamp(p.baseline_window.to);
    $('caResetFocus').hidden=state.focus===null;
    const value=k=>D.metric(a,p.current_window,k),base=k=>D.metric(b,p.baseline_window,k),show=(k,v)=>v===null?'未取得':k==='money'?money(v):compact(v);
    const delta=k=>'<span class="ca-delta '+(base(k)<0?'':D.tone(value(k),base(k)))+'">'+esc(D.change(value(k),base(k)))+'</span>';
    const cards=[['所选范围 · 消费','money'],['用量请求','requests'],['Tokens','tokens']].map(([label,k])=>[label,show(k,value(k)),delta(k)+' · 对照 '+esc(show(k,base(k)))]);
    const split=state.bundle.changes?.summary_split;
    if(split&&a.available)cards[2][2]+='<br>输入 '+esc(compact(split.input_tokens))+' · 输出 '+esc(compact(split.output_tokens));
    cards.push(['平均 RPM / TPM',a.available?compact(t.requests/minutes)+' / '+compact(t.tokens/minutes):'未取得','对照 '+esc(show('rpm',base('rpm')))+' / '+esc(show('tpm',base('tpm')))+'<br>RPM '+delta('rpm')+' · TPM '+delta('tpm')]);
    $('caSummary').innerHTML=cards.map(([label,v,foot])=>'<div class="stat-card"><div class="stat-label">'+label+'</div><div class="stat-value num">'+v+'</div><div class="stat-sub">'+foot+'</div></div>').join('');
    $('caActivity').textContent=D.activity(state.bundle.activity).text+'。';
    let insight=D.assess(p);
    if(a.available&&b.available&&amount(t)<amount(b.totals)&&t.requests>=b.totals.requests&&t.tokens>=b.totals.tokens)insight+='；消费下降但调用未同步下降，可查看模型、销售分组的变化。';
    $('caInsight').textContent=insight+'。下方变化分布与请求质量均对应上述统计范围；仅提供排查线索，不判断客户流失或故障原因。';
  }
  function exportTrend(){
    const r=state.report;if(!r)return;const D=window.customerAnalysisDisplay,v=(x,w,k)=>{const n=D.metric(x,w,k);return n===null?'':k==='money'?n.toFixed(2):+n.toFixed(4);};
    D.csv('用量趋势-'+r.plan.grain+'-'+r.plan.date+'.csv',['时段','开始(北京)','结束(北京)','消费(元)','对照消费(元)','请求','对照请求','Tokens','对照Tokens','平均RPM','平均TPM'],
      r.points.map(p=>[p.label,stamp(p.current_window.from),stamp(p.current_window.to),v(p.current,p.current_window,'money'),v(p.baseline_value,p.baseline_window,'money'),v(p.current,p.current_window,'requests'),v(p.baseline_value,p.baseline_window,'requests'),v(p.current,p.current_window,'tokens'),v(p.baseline_value,p.baseline_window,'tokens'),v(p.current,p.current_window,'rpm'),v(p.current,p.current_window,'tpm')]));
  }
  function render(){
    const report=state.report;if(!report)return;const points=report.points,plan=report.plan;
    renderSummary();
    const baseline=plan.baseline==='previous_7_days'?'前一段连续七天':plan.baseline==='previous_month_same_progress'?'上月同进度':plan.baseline==='week'?'上周同一时段':plan.baseline==='workday'?'上一个工作日同一时段':plan.baseline.startsWith('date:')?plan.baseline.slice(10)+' 同一时段':'前一天同一时段';
    $('caRange').textContent=points.length?stamp(points[0].current_window.from)+' → '+stamp(points.at(-1).current_window.to)+' · 对比 '+baseline+'（北京）':'';
    const complete=points.filter(p=>p.current.available&&p.baseline_value.available).length;
    const viewed=points[state.selected]||points.at(-1),days=w=>+((w.to-w.from)/86400).toFixed(1),uneven=viewed&&days(viewed.current_window)!==days(viewed.baseline_window);
    $('caCoverage').textContent=(uneven?'注意：'+viewed.label+' 本期 '+days(viewed.current_window)+' 天、对照 '+days(viewed.baseline_window)+' 天（'+(days(viewed.baseline_window)<days(viewed.current_window)?'对照':'本期')+'较短），总量涨跌受天数影响，建议看平均 RPM / TPM。':'')+'可比较 '+complete+'/'+points.length+' 个时间桶。资料缺失处断开，不按零计算；完整日总量仍可来自已核验日汇总，不代表每个小时都已保留；点击时段可看上方汇总。RPM / TPM 为该桶总量除以实际分钟数，不是分钟峰值。';
    const selected=names[state.metric];
    $('caTableHead').innerHTML='<tr><th>时段</th><th class="ca-right">'+selected+'</th><th class="ca-right">对照值</th><th class="ca-right">变化量</th><th class="ca-right">变化</th><th class="ca-right">用量请求</th><th class="ca-right">Tokens</th><th class="ca-right">平均 RPM</th><th class="ca-right">平均 TPM</th></tr>';
    $('caRows').innerHTML=points.map((p,i)=>{const a=metric(p.current,p.current_window),b=metric(p.baseline_value,p.baseline_window),t=p.current.totals,n=(p.current_window.to-p.current_window.from)/60,d=a===null||b===null?null:a-b;return '<tr><td><button type="button" class="g-link" data-ca-point="'+i+'">'+esc(p.label)+'</button></td><td class="ca-right">'+fmt(a)+'</td><td class="ca-right">'+fmt(b)+'</td><td class="ca-right '+(d<0?'ca-negative':d>0?'ca-positive':'')+'">'+(d===null?'—':(d>0?'+':'')+fmt(d))+'</td><td class="ca-right '+(d<0?'ca-negative':d>0?'ca-positive':'')+'">'+window.customerAnalysisDisplay.change(a,b)+'</td><td class="ca-right">'+(t?compact(t.requests):'—')+'</td><td class="ca-right">'+(t?compact(t.tokens):'—')+'</td><td class="ca-right">'+(t?compact(t.requests/n):'—')+'</td><td class="ca-right">'+(t?compact(t.tokens/n):'—')+'</td></tr>';}).join('');
    draw(points,baseline);panels.renderDetails();
  }
  function draw(points,baseline){
    if(!window.echarts){$('caChart').textContent='图表组件未加载，明细表仍可查看。';return;}
    const el=$('caChart'),css=getComputedStyle($('usageAnalysisView')),text=css.getPropertyValue('--text').trim()||'#e2e8f0',muted=css.getPropertyValue('--text-muted').trim()||'#94a3b8',border=css.getPropertyValue('--border').trim()||'#303246';
    if(state.chart){state.chart.dispose();state.chart=null;}
    state.chart=echarts.init(el,{textStyle:{color:text},bar:{label:{color:text,textBorderWidth:0}}});
    const bar=['day','week','month'].includes(state.report.plan.grain);
    const warm=css.getPropertyValue('--ca-series').trim()||'#d8b77a',compare=css.getPropertyValue('--ca-compare').trim()||'#929fb3';
    const opt={animation:false,textStyle:{fontFamily:'-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif'},grid:{left:22,right:26,top:48,bottom:20,containLabel:true},legend:{top:12,right:22,itemWidth:18,itemHeight:7,textStyle:{color:muted,fontSize:11}},tooltip:{trigger:'axis',confine:true,backgroundColor:css.getPropertyValue('--surface').trim()||'#1a1d27',borderColor:border,textStyle:{color:text,fontSize:12},valueFormatter:v=>fmt(v)},xAxis:{type:'category',data:points.map(p=>p.label),axisLabel:{color:muted,fontSize:11,margin:12,hideOverlap:true},axisLine:{lineStyle:{color:border}},axisTick:{show:false}},yAxis:{type:'value',axisLabel:{color:muted,fontSize:11,formatter:v=>fmt(v)},splitLine:{lineStyle:{color:border,type:'dashed'}},axisLine:{show:false}},series:[{name:'所选时段',type:bar?'bar':'line',barMaxWidth:32,showSymbol:false,connectNulls:false,data:points.map(p=>metric(p.current,p.current_window)),itemStyle:{color:warm,borderRadius:bar?[3,3,0,0]:0},lineStyle:{width:2.5}},{name:baseline,type:bar?'bar':'line',barMaxWidth:32,showSymbol:false,connectNulls:false,data:points.map(p=>metric(p.baseline_value,p.baseline_window)),itemStyle:{color:compare,borderRadius:bar?[3,3,0,0]:0},lineStyle:{type:'dashed',width:1.5}}]};
    (state.chart.__monitorSetOption||state.chart.setOption).call(state.chart,opt,true);state.chart.on('click',p=>{state.focus=p.dataIndex;query(false,true);});
  }
  window.addEventListener('resize',()=>{if(state.active){if(state.chart)state.chart.resize();if(panels)panels.resize();}});
  window.addEventListener('monitor-theme-change',()=>{if(state.active)render();});
  window.addEventListener('monitor:navigate',e=>{if(state.active&&e.detail?.tab!=='usage')close(false);});
  if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',install,{once:true});else install();
})();
