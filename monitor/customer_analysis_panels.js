'use strict';
window.customerAnalysisDisplay={
 metric(v,w,k){if(!v?.available||!v.totals||!w||w.to<=w.from)return null;const t=v.totals,n=(w.to-w.from)/60;return k==='money'?(t.consume_quota-t.refund_quota)/500000:k==='rpm'?t.requests/n:k==='tpm'?t.tokens/n:t[k];},
 percent(a,b){return a===null||b===null||b<=0?null:(a/b-1)*100;},
 tone(a,b,badWhenUp=false){if(a==null||b==null||a===b||!Number.isFinite(a)||!Number.isFinite(b))return '';return (a>b)!==badWhenUp?'ca-positive':'ca-negative';},
 change(a,b){if(a===null&&b===null)return '本期与对照资料均不足';if(a===null)return '本期资料不足，无法比较';if(b===null)return '对照资料不足，无法比较';if(a===b)return '持平';if(b===0)return a>0?'新增 · 对照为零':'对照为零';if(b<0)return '负基数，不计算涨跌率';const v=(a/b-1)*100;return (v>0?'↑ +':'↓ ')+v.toFixed(1)+'%';},
 range(w){const date=t=>new Date((t+28800)*1000).toISOString().slice(0,10);return (w.from+28800)%86400===0&&w.to-w.from===86400?date(w.from)+' 全天':new Date((w.from+28800)*1000).toISOString().slice(0,16).replace('T',' ')+' → '+new Date((w.to+28800)*1000).toISOString().slice(0,16).replace('T',' ');},
 csv(name,header,rows){const q=v=>{const s=String(v??'');return /[",\n]/.test(s)?'"'+s.replace(/"/g,'""')+'"':s;};const text='\ufeff'+[header,...rows].map(r=>r.map(q).join(',')).join('\r\n');const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([text],{type:'text/csv;charset=utf-8'}));a.download=name;document.body.appendChild(a);a.click();setTimeout(()=>{URL.revokeObjectURL(a.href);a.remove();},0);},
 activity(a){if(!a||!a.available)return {text:'使用记录未取得',idle:null};const day=t=>new Date((t+28800)*1000).toISOString().slice(0,10),from=day(a.history_from_ts);if(!a.used)return {text:'本地数据（'+from+' 起）内没有使用记录',idle:null,never:true};const last=a.precision==='hour'?new Date((a.last_active_ts+28800)*1000).toISOString().slice(0,13).replace('T',' ')+':00':day(a.last_active_ts),first=day(a.first_day_ts);return {text:'最后使用 '+last+(a.idle_days>0?'（已 '+a.idle_days+' 天未用）':'')+' · 最早记录 '+first+(a.first_day_ts<=a.history_from_ts?'（本地数据起点，可能更早）':''),idle:a.idle_days,last};},
 attention(r){const p=r.point,flags=[];if(r.activity?.available&&r.activity.used&&r.activity.idle_days>=3)flags.push(r.activity.idle_days+' 天未用');if(p.baseline_value?.available&&p.baseline_value.totals.requests>=20&&p.request_change_percent!==null&&p.request_change_percent<=-30)flags.push('请求降 '+Math.abs(p.request_change_percent).toFixed(0)+'%');return flags;},
 assess(p){if(!p.current?.available||!p.baseline_value?.available)return '资料待补齐';const a=p.current.totals,b=p.baseline_value.totals;if(a.requests===0&&b.requests===0&&a.tokens===0&&b.tokens===0)return '两期均无使用';if(a.requests===b.requests&&a.tokens===b.tokens)return '使用持平';if(b.requests===0&&a.requests>0)return '新增使用';const r=a.requests-b.requests,t=a.tokens-b.tokens;if(r<0&&t<0)return '请求与 Tokens 均下降';if(r>0&&t>0)return '请求与 Tokens 均增长';return '请求'+(r===0?'持平':r>0?'增长':'下降')+'，Tokens '+(t===0?'持平':t>0?'增长':'下降');}
};
// Product panels use only the scoped backend DTOs. No financial approximation.
window.createCustomerAnalysisPanels=function(H){
 const {$,esc,stamp,money,compact,state,names,onCustomer,onDay,onHour,onPeriod}=H,charts=new Map();let overview=null,details=null;const D=window.customerAnalysisDisplay;
 const amt=t=>t.consume_quota-t.refund_quota,delta=n=>n===null||n===undefined?'—':(n>0?'↑ +':n<0?'↓ ':'')+n.toFixed(1)+'%';
 const day=t=>new Date((t+28800)*1000).toISOString().slice(0,10);
 const metric=(v,w)=>window.customerAnalysisDisplay.metric(v,w,state.metric);
 const format=v=>v==null?'未取得':state.metric==='money'?money(v):compact(v);
 function install(){
  const o=document.createElement('div');o.id='caOverview';o.hidden=true;o.innerHTML='<div class="card"><div class="card-header ca-section-head"><div><h3>客户同时段对比</h3><p>先看请求与 Tokens 的变化，再结合消费金额判断。</p></div></div><div class="ca-overview-tools"><input class="uinput" id="caOverviewSearch" type="search" placeholder="客户名称或账号" aria-label="搜索客户或账号"><label class="ca-field">对比周期<select class="uinput" id="caOverviewPeriod"><option value="day">所选日 · 对照日</option><option value="week">近7天 · 前7天</option><option value="month">本月 · 上月同进度</option></select></label><label class="ca-field">排序<select class="uinput" id="caOverviewSort"><option value="requests">请求降幅优先</option><option value="tokens">Tokens 降幅优先</option><option value="money">消费金额优先</option><option value="idle">未使用天数最多</option></select></label><label class="ca-check"><input type="checkbox" id="caDeclinesOnly">只看请求与 Tokens 均下降</label><label class="ca-check"><input type="checkbox" id="caAttentionOnly">只看需要关注</label><button type="button" class="g-link" id="caOverviewExport">导出 CSV</button></div><p class="ca-note" id="caOverviewRange"></p><div class="ca-table-scroll"><table><thead><tr><th>客户 / 账号数</th><th class="ca-right">消费金额 / 变化</th><th class="ca-right">用量请求 / 变化</th><th class="ca-right">Tokens / 变化</th><th>使用变化</th><th>最后使用</th><th></th></tr></thead><tbody id="caOverviewRows"></tbody></table></div></div><p class="ca-note">比较当前关联账号的相同时段。金额下降不一定是调用减少；用量变化不直接等于客户流失。“需要关注”＝已 3 天以上未使用，或对照期请求不少于 20 次且请求下降 30% 以上；只在页面上标出，不发送通知。</p>';$('usageAnalysisView').appendChild(o);
  const d=document.createElement('div');d.id='caDetailPanels';d.innerHTML='<div id="caDetailStatus" class="ca-status" role="status"></div><div class="card"><div class="card-header ca-section-head"><div><h3>每日用量</h3><p>日级观察窗口 · 点击柱子查看当天</p></div><label class="ca-field">观察天数<select class="uinput" id="caDays"><option value="7">近7天</option><option value="14">近14天</option><option value="30">近30天</option><option value="90">近90天</option></select></label></div><div id="caDailyChart" class="ca-chart"></div><p id="caDailyRange" class="ca-note"></p></div>'+
   '<div class="card"><div class="card-header ca-section-head"><div><h3>使用时段</h3><p>近七天 · 一行一天，一格一小时 · 点击格子查看分钟</p></div></div><div class="ca-heat-scroll"><div id="caHeat" class="ca-heat"></div></div><div id="caHeatScale" class="ca-note"></div><p id="caPeakNote" class="ca-note"></p></div>'+
   '<div class="ca-secondary-grid"><div class="card"><div class="card-header ca-section-head"><div><h3>变化来自哪里？</h3><p>与所选范围一致，保留已停止使用的对照项</p></div><select class="uinput" id="caDimension" aria-label="用量分布维度"><option value="account">按账号</option><option value="model">按模型</option><option value="group">按销售分组</option><option value="channel">按渠道</option><option value="token">按令牌</option></select></div><div class="ca-overview-tools"><label class="ca-field">查看指标<select class="uinput" id="caBreakMetric"><option value="requests">用量请求</option><option value="tokens">Tokens</option><option value="money">消费金额</option><option value="rpm">平均 RPM</option><option value="tpm">平均 TPM</option></select></label><label class="ca-field">排序<select class="uinput" id="caBreakSort"><option value="decrease">减少最多</option><option value="increase">增长最多</option><option value="current">本期用量最多</option></select></label><button type="button" class="g-link" id="caBreakExport">导出 CSV</button></div><p id="caBreakRange" class="ca-note"></p><div class="ca-table-scroll"><table><thead id="caBreakHead"></thead><tbody id="caBreakRows"></tbody></table></div></div>'+
   '<div class="card"><div class="card-header ca-section-head"><div><h3>请求质量</h3><p>已记录尝试 · 不等同于客户最终失败率</p></div></div><p id="caQualityRange" class="ca-note"></p><div id="caQualityCards"></div><p id="caQualitySignal" class="ca-note"></p><details class="ca-method"><summary>如何理解这些质量指标？</summary><p class="ca-note">上游重试可能形成多条记录；异常尝试占比不是客户最终失败率。不含无法归属的前置拒绝。FRT 是中转站观测到首条上游数据的延迟，不保证有效首字；P95 是合并直方图得到的区间。此处不展示最终失败率或超时率。</p></details></div></div>';$('caResults').appendChild(d);
  $('caOverviewSearch').oninput=renderOverview;$('caOverviewSort').onchange=renderOverview;$('caDeclinesOnly').onchange=renderOverview;$('caAttentionOnly').onchange=renderOverview;$('caOverviewPeriod').onchange=()=>onPeriod();$('caOverviewExport').onclick=exportOverview;$('caDimension').onchange=renderBreakdown;$('caBreakMetric').onchange=renderBreakdown;$('caBreakSort').onchange=renderBreakdown;$('caBreakExport').onclick=exportBreakdown;
  $('caOverviewRows').onclick=e=>{const b=e.target.closest('[data-ca-customer]');if(b)onCustomer(b.dataset.caCustomer);};
  $('caHeat').onclick=e=>{const b=e.target.closest('[data-ca-hour]');if(b)onHour(Number(b.dataset.caHour));};
 }
 function renderOverview(){
  if(!overview)return;const rows=overviewRows();
  const w=overview.window,period={day:'所选日对比对照日',week:'近7天对比前7天',month:'本月对比上月同进度'}[overview.period||'day'],flagged=overview.rows.filter(r=>D.attention(r).length).length;$('caOverviewRange').textContent=period+'：'+stamp(w.current_window.from)+' → '+stamp(w.current_window.to)+'，对比 '+stamp(w.baseline_window.from)+' → '+stamp(w.baseline_window.to)+'（北京）；'+overview.rows.length+' 家客户，'+flagged+' 家需要关注。';
  $('caOverviewRows').innerHTML=rows.map(r=>{const p=r.point,a=p.current,explain=D.assess(p),flags=D.attention(r),act=D.activity(r.activity);const cell=(key,format)=>{const x=D.metric(a,p.current_window,key),y=D.metric(p.baseline_value,p.baseline_window,key),d=x===null||y===null?null:x-y;return '<td class="ca-right">'+(x===null?'未取得':format(x))+'<small class="ca-change '+(d<0?'ca-negative':d>0?'ca-positive':'')+'">'+D.change(x,y)+'</small></td>';};return '<tr><td><button type="button" class="g-link" data-ca-customer="'+r.group_id+'">'+esc(r.name)+'</button><small class="ca-change">'+r.members+' 个账号</small></td>'+cell('money',money)+cell('requests',compact)+cell('tokens',compact)+'<td>'+explain+flags.map(f=>'<span class="ca-flag">'+esc(f)+'</span>').join('')+'</td><td><small class="ca-change">'+esc(act.last?act.last+(act.idle>0?' · '+act.idle+' 天前':''):act.never?'无使用记录':'未取得')+'</small></td><td><button type="button" class="g-link" data-ca-customer="'+r.group_id+'">查看分析 →</button></td></tr>';}).join('')||'<tr><td colspan="7">没有符合条件的客户。</td></tr>';
 }
 function overviewRows(){
  const q=$('caOverviewSearch').value.trim().toLowerCase(),only=$('caDeclinesOnly').checked,attn=$('caAttentionOnly').checked,sort=$('caOverviewSort').value;
  let rows=overview.rows.filter(r=>(!q||(r.name+' '+state.users.filter(u=>Number(u.group_id||0)===Number(r.group_id)).map(u=>u.username||'').join(' ')).toLowerCase().includes(q))&&(!only||r.point.request_change_percent<0&&r.point.token_change_percent<0)&&(!attn||D.attention(r).length>0));
  const idle=r=>r.activity?.available&&r.activity.used?r.activity.idle_days:-1;
  rows.sort((a,b)=>sort==='idle'?idle(b)-idle(a):sort==='money'?(b.point.current.available?amt(b.point.current.totals):-Infinity)-(a.point.current.available?amt(a.point.current.totals):-Infinity):((sort==='tokens'?a.point.token_change_percent:a.point.request_change_percent)??Infinity)-((sort==='tokens'?b.point.token_change_percent:b.point.request_change_percent)??Infinity));
  return rows;
 }
 function exportOverview(){
  if(!overview)return;const pct=v=>v==null?'':v.toFixed(1)+'%',val=(v,k)=>{const x=D.metric(v.point[k==='b'?'baseline_value':'current'],v.point[k==='b'?'baseline_window':'current_window'],'money');return x===null?'':x.toFixed(2);},tot=(v,side,f)=>v.point[side]?.available?v.point[side].totals[f]:'';
  D.csv('客户总览-'+(overview.period||'day')+'-'+new Date((overview.window.current_window.from+28800)*1000).toISOString().slice(0,10)+'.csv',['客户','账号数','本期消费(元)','对照消费(元)','消费变化','本期请求','对照请求','请求变化','本期Tokens','对照Tokens','Tokens变化','最后使用','未使用天数','需要关注'],
   overviewRows().map(r=>{const act=D.activity(r.activity);return [r.name,r.members,val(r,'a'),val(r,'b'),pct(r.point.money_change_percent),tot(r,'current','requests'),tot(r,'baseline_value','requests'),pct(r.point.request_change_percent),tot(r,'current','tokens'),tot(r,'baseline_value','tokens'),pct(r.point.token_change_percent),act.last||(act.never?'无使用记录':''),act.idle??'',D.attention(r).join('；')];}));
 }
 function setOverview(data){overview=data;$('caOverviewPeriod').value=data.period||'day';$('caOverview').hidden=false;renderOverview();}
 function clearDetails(){details=null;dispose();$('caDailyChart').textContent='正在读取日用量…';$('caDetailStatus').textContent='正在读取日趋势、忙闲、分布和质量…';for(const id of ['caHeat','caBreakRows','caQualityCards'])$(id).innerHTML='';for(const id of ['caBreakRange','caQualityRange','caPeakNote','caHeatScale','caDailyRange','caQualitySignal'])$(id).textContent='';}
 function setDetails(data){details=data;$('caDetailStatus').textContent='';renderDetails();}
 // The heat map and request quality arrive after the core result. A part
 // from another summary version is not mixed in: the user is asked to refresh.
 function setExtra(extra){if(!details)return;details.__extra='done';if(extra.version!==details.version){details.__extra='stale';}else{for(const k of ['heat','heat_reason','quality','baseline_quality','quality_note'])details[k]=extra[k];}renderHeat();renderQuality();}
 function extraError(message){if(!details)return;details.__extra='error';details.__extraError=message;renderHeat();renderQuality();}
 function extraPending(){const s=details?.__extra;if(!s||s==='done')return '';return s==='pending'?'正在读取…':s==='stale'?'汇总版本刚刚更新，请点击更新分析重新读取。':'暂未取得：'+(details.__extraError||'请稍后重试');}
 function detailsError(message){$('caDetailStatus').textContent=message;}
 function renderDetails(){
  if(!details)return;renderDaily();renderHeat();renderBreakdown();renderQuality();
 }
 function plot(id,points,kind,click){
  if(!window.echarts){$(id).textContent='图表组件未加载，请刷新；明细和其他统计仍可查看。';return;}const el=$(id),css=getComputedStyle(el),text=css.getPropertyValue('--text').trim()||'#e2e8f0',muted=css.getPropertyValue('--text-muted').trim()||'#94a3b8',border=css.getPropertyValue('--border').trim()||'#303246';
  let c=charts.get(id);if(!c){c=echarts.init(el,{textStyle:{color:text},bar:{label:{color:text,textBorderWidth:0,textShadowBlur:0}}});charts.set(id,c);}
  const options={animation:false,textStyle:{fontFamily:'-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif'},grid:{left:22,right:26,top:42,bottom:20,containLabel:true},tooltip:{trigger:'axis',confine:true,backgroundColor:css.getPropertyValue('--surface').trim()||'#1a1d27',borderColor:border,textStyle:{color:text,fontSize:12},valueFormatter:v=>format(v)},xAxis:{type:'category',data:points.map(p=>p.label),axisLabel:{color:muted,fontSize:11,margin:12,hideOverlap:true},axisLine:{lineStyle:{color:border}},axisTick:{show:false}},yAxis:{type:'value',axisLabel:{color:muted,fontSize:11,formatter:format},splitLine:{lineStyle:{color:border,type:'dashed'}}},series:[{type:kind,barMaxWidth:36,name:'用量',data:points.map(p=>metric(p.current,p.current_window)),itemStyle:{color:css.getPropertyValue('--ca-series').trim()||'#d8b77a',borderRadius:[3,3,0,0]},label:{show:kind==='bar'&&el.clientWidth>=600&&points.length<=14,color:text,position:'top',fontSize:11,opacity:1,textBorderWidth:0,textShadowBlur:0,distance:8,formatter:p=>format(p.value)}}]};
  (c.__monitorSetOption||c.setOption).call(c,options,true);c.off('click');if(click)c.on('click',p=>click(points[p.dataIndex]));
 }
 function renderDaily(){if(!details)return;const count=Number($('caDays').value)||7,points=(details.daily?.points||[]).slice(-count),missing=points.filter(p=>!p.current.available).length;plot('caDailyChart',points,'bar',p=>onDay(day(p.current_window.from)));$('caDailyRange').textContent=points.length?'近'+points.length+'天日用量'+(missing?'（其中 '+missing+' 天资料未取得，图中留空，不按零计算）':'')+'；今天只包含已完成时段。切换天数仅改本图，不改变所选分析范围；点击柱子才切换日期。':'该范围暂无已完成日汇总。';}
 function renderHeat(){
  if(extraPending()){$('caHeat').innerHTML='<span class="ca-heat-empty">'+esc(extraPending())+'</span>';$('caHeatScale').innerHTML='';$('caPeakNote').textContent='';return;}
  const points=details.heat?.points||[],values=points.map(p=>metric(p.current,p.current_window)),max=Math.max(0,...values.filter(x=>x!==null)),known=points.filter(p=>p.current.available).length;
  if(points.length!==168||(!known&&details.heat_reason)){$('caHeat').innerHTML='<span class="ca-heat-empty">'+esc(details.heat_reason||'该范围小时资料未取得。')+'</span>';$('caHeatScale').innerHTML='';$('caPeakNote').textContent='不从日总量推算小时分布。';return;}
  let html='<div></div>'+Array.from({length:24},(_,h)=>'<div class="ca-heat-label">'+String(h).padStart(2,'0')+'</div>').join('');
  for(let i=0;i<7;i++){html+='<div class="ca-heat-label">'+day(points[i*24].current_window.from).slice(5)+'</div>';for(let h=0;h<24;h++){const p=points[i*24+h],v=values[i*24+h],level=v===null?'missing':v<=0?'0':String(Math.min(6,Math.max(1,Math.ceil(v/(max||1)*6))));html+='<button type="button" class="ca-heat-cell ca-heat-'+level+'" data-ca-hour="'+p.current_window.from+'" title="'+esc(stamp(p.current_window.from)+' · '+format(v))+'" aria-label="'+esc(stamp(p.current_window.from)+' '+format(v))+'">'+(v===null?'—':v===max&&max>0?'峰':v===0?'0':'')+'</button>';}}
  $('caHeat').innerHTML=html;$('caHeatScale').innerHTML='<span>低 </span>'+Array.from({length:6},(_,i)=>'<span class="ca-heat-chip ca-heat-'+(i+1)+'" title="≤ '+esc(format(max*(i+1)/6))+'"></span>').join('')+'<span> 高 · 灰色横线表示资料不齐或时段尚未完成</span>';
  $('caPeakNote').textContent='当前指标：'+names[state.metric]+'。“峰”是这七天已取得小时中当前指标最高的一小时，并列最高均标记；不是分钟峰值或容量上限。已取得 '+known+'/168 小时。';
 }
 function renderBreakdown(){
  if(!details)return;const d=details.changes,which=$('caDimension').value||'account',key=$('caBreakMetric').value||'requests',sort=$('caBreakSort').value||'decrease';
  const growing=sort==='increase',sign=growing?1:-1;
  const metricName=names[key],show=n=>n===null?'未取得':key==='money'?money(n):compact(n);
  const values=p=>[window.customerAnalysisDisplay.metric(p.current,p.current_window,key),window.customerAnalysisDisplay.metric(p.baseline_value,p.baseline_window,key)];
  const diff=p=>{const [a,b]=values(p);return a===null||b===null?null:a-b;};
  $('caBreakRange').textContent=stamp(details.window.from)+' → '+stamp(details.window.to)+'，对照 '+stamp(details.baseline_window.from)+' → '+stamp(details.baseline_window.to)+'（北京）。'+(which==='channel'?'渠道不等于供应商。':'各维度重排同一批事实，不可跨维度相加。')+(growing?' 增长构成＝该项增长量÷所有增长项合计。':' 下降构成＝该项减少量÷所有减少项合计，增长抵消不混入分母。');
  const split=!!d?.split_available,cols=split?7:6,fmtSplit=s=>s?compact(s.input_tokens)+' / '+compact(s.output_tokens):'—';
  $('caBreakHead').innerHTML='<tr><th>项目</th><th class="ca-right">本期'+metricName+'</th><th class="ca-right">对照值</th><th class="ca-right">变化量</th><th class="ca-right">变化率</th><th class="ca-right">'+(growing?'增长构成':'下降构成')+'</th>'+(split?'<th class="ca-right">本期输入 / 输出 Tokens</th>':'')+'</tr>';
  if(!d){$('caBreakRows').innerHTML='<tr><td colspan="6">对照资料未取得。</td></tr>';return;}
  if(which==='token'&&!d.token_dimension){$('caBreakRows').innerHTML='<tr><td colspan="'+cols+'">'+esc(d.dimension_reason||'所选范围的资料不区分令牌')+'</td></tr>';return;}
  const rows=[...(d.rows[which]||[])],drops=rows.reduce((n,r)=>{const v=diff(r.point);return n+(v!==null&&v*sign>0?v*sign:0);},0);
  rows.sort((a,b)=>{if(sort==='current')return (values(b.point)[0]??-Infinity)-(values(a.point)[0]??-Infinity);const av=diff(a.point),bv=diff(b.point);return sort==='increase'?(bv??-Infinity)-(av??-Infinity):(av??Infinity)-(bv??Infinity);});
  const row=(label,p,total=false,s=null)=>{const [a,b]=values(p),delta=diff(p);return '<tr'+(total?' class="ca-total"':'')+'><td>'+esc(label)+'</td><td class="ca-right">'+show(a)+'</td><td class="ca-right">'+show(b)+'</td><td class="ca-right '+(delta<0?'ca-negative':delta>0?'ca-positive':'')+'">'+(delta===null?'—':(delta>0?'+':'')+show(delta))+'</td><td class="ca-right '+window.customerAnalysisDisplay.tone(a,b)+'">'+window.customerAnalysisDisplay.change(a,b)+'</td><td class="ca-right">'+(!total&&delta!==null&&delta*sign>0&&drops>0?(delta*sign/drops*100).toFixed(1)+'%':'—')+'</td>'+(split?'<td class="ca-right">'+fmtSplit(s)+'</td>':'')+'</tr>';};
  $('caBreakRows').innerHTML=rows.map(r=>row(r.label,r.point,false,r.split)).join('')+row('本维度合计',d.summary,true,d.summary_split)+(!split&&d.dimension_reason?'<tr><td colspan="'+cols+'" class="ca-note">'+esc(d.dimension_reason)+'</td></tr>':'');
 }
 function exportBreakdown(){
  const d=details?.changes;if(!d)return;const which=$('caDimension').value||'account',dimName={account:'账号',model:'模型',group:'销售分组',channel:'渠道',token:'令牌'}[which];
  if(which==='token'&&!d.token_dimension)return;const tot=(v,f)=>v?.available?v.totals[f]:'',yuan=v=>v?.available?((v.totals.consume_quota-v.totals.refund_quota)/500000).toFixed(2):'';
  D.csv('变化来源-'+dimName+'-'+day(details.window.from)+'.csv',[dimName,'本期请求','对照请求','本期Tokens','对照Tokens','本期消费(元)','对照消费(元)','本期输入Tokens','本期输出Tokens','对照输入Tokens','对照输出Tokens'],
   (d.rows[which]||[]).map(r=>[r.label,tot(r.point.current,'requests'),tot(r.point.baseline_value,'requests'),tot(r.point.current,'tokens'),tot(r.point.baseline_value,'tokens'),yuan(r.point.current),yuan(r.point.baseline_value),r.split?.input_tokens??'',r.split?.output_tokens??'',r.baseline_split?.input_tokens??'',r.baseline_split?.output_tokens??'']));
 }
 function renderQuality(){
  if(extraPending()){$('caQualityRange').textContent=extraPending();$('caQualityCards').innerHTML='';$('caQualitySignal').textContent='';return;}
  const a=details.quality,b=details.baseline_quality,w=details.window,other=details.baseline_window,D=window.customerAnalysisDisplay;
  const qa=a?.window?.to?a.window:w,qb=b?.window?.to?b.window:other;
  $('caQualityRange').textContent='本期 '+stamp(qa.from)+' → '+stamp(qa.to)+'；对照 '+stamp(qb.from)+' → '+stamp(qb.to)+'（北京）。'+(!a?.available?'本期：'+(a?.reason||'未取得')+'。':'')+(!b?.available?'对照：'+(b?.reason||'未取得')+'。':'')+(details.quality_note?' '+details.quality_note+'。':'');
  const val=(q,key)=>q?.available?q[key]:null,rate=q=>q?.available&&q.attempts>0?(q.failed+q.anomaly)/q.attempts*100:null;
  const colored=(text,x,y,bad=false)=>'<span class="ca-delta '+D.tone(x,y,bad)+'">'+esc(text)+'</span>';
  const p95=q=>!q?.available?'资料不齐':!q.frt_available?'延迟观测未核验':q.frt_observed===0?'无有效观测':!q.frt_p95?'区间未取得':q.frt_p95.upper_ms===null?'>'+q.frt_p95.lower_ms/1000+' 秒':q.frt_p95.lower_ms/1000+'–'+q.frt_p95.upper_ms/1000+' 秒';
  const numeric=(label,key,bad=false)=>{const x=val(a,key),y=val(b,key);return [label,x===null?'资料不齐':compact(x),(y===null?'':'对照 '+esc(compact(y))+' · ')+colored(D.change(x,y),x,y,bad)];};
  const rows=[numeric('已记录尝试','attempts'),numeric('正常交付记录','success'),numeric('上游错误记录','failed',true),numeric('交付异常记录','anomaly',true)];
  const ar=rate(a),br=rate(b),diff=ar!==null&&br!==null?ar-br:null;
  const rateLabel=(q,r)=>!q?.available?'资料不齐':q.attempts===0?'无请求 · 不适用':r===null?'不适用':r.toFixed(2)+'%';
  rows.push(['异常尝试占比',rateLabel(a,ar),'对照 '+rateLabel(b,br)+(diff!==null?' · '+colored((diff>0?'↑ +':diff<0?'↓ ':'')+diff.toFixed(2)+' 个百分点',ar,br,true):'')]);
  let latency='';
  if(a?.available&&b?.available&&a.frt_available&&b.frt_available&&a.frt_p95&&b.frt_p95){
   const x=a.frt_p95,y=b.frt_p95;
   if(x.lower_ms===y.lower_ms&&x.upper_ms===y.upper_ms)latency=' · 同一区间';
   else if(y.upper_ms!==null&&x.lower_ms>=y.upper_ms)latency=' · '+colored('↑ 延迟区间升高',1,0,true);
   else if(x.upper_ms!==null&&x.upper_ms<=y.lower_ms)latency=' · '+colored('↓ 延迟区间降低',0,1,true);
  }
  rows.push(['首响应 P95 区间',p95(a),'对照 '+esc(p95(b))+latency+'；有效观测 '+(a?.available&&a.frt_available?compact(a.frt_observed):'未核验')+' / '+(b?.available&&b.frt_available?compact(b.frt_observed):'未核验')]);
  rows.push(numeric('分钟峰值 · 用量 RPM','peak_usage_rpm'),numeric('分钟峰值 · 尝试 RPM','peak_attempt_rpm'),numeric('分钟峰值 TPM','peak_tpm'));
  $('caQualityCards').innerHTML=rows.map(([k,v,note])=>'<div class="stat-card"><div class="stat-label">'+esc(k)+'</div><div class="stat-value num">'+esc(v)+'</div><div class="stat-sub">'+note+'</div></div>').join('');
  $('caQualitySignal').textContent=(ar!==null&&br!==null?(ar>br?'异常尝试占比较对照升高，可结合变化最大的账号、模型进一步检查。':'异常尝试占比未较对照升高。')+'这只是排查线索，不能据此认定掉量原因。':'质量对照资料或尝试基数不足，不判断是否因质量变化而掉量。')+' 颜色：用量上升绿、下降红；错误与延迟上升红、下降绿；持平灰。';
 }
 function dispose(){for(const c of charts.values())c.dispose();charts.clear();}
 function resize(){for(const c of charts.values())c.resize();}
 return {install,setOverview,clearDetails,setDetails,setExtra,extraError,detailsError,renderDaily,renderDetails,dispose,resize,exportOverview,exportBreakdown};
};
