(()=>{
'use strict';
const {register,escape:h,stamp,el}=window.MonitorWB;
const titles={network_blocked:'网络授权待核，未发送',superseded:'已被新预览替代',unchecked:'未检查',prepared:'待确认',unknown:'创建结果未知，禁止重发',dispatching:'发送待核',pending_lookup:'待查询',accepted:'已受理',queued:'排队中',running:'生成中',failed:'执行失败',rejected:'创建被拒',succeeded:'生成成功',expired:'云端过期',cancelled:'云端取消',wait_timeout:'本地等待超时',limited:'查询限流',stopped:'已停止本地等待',paused:'已暂停',query_unknown:'查询结果未知',query_error:'查询返回错误',unverified:'未核验',available:'核验时可取',unavailable:'交付不可用'};
const status=s=>titles[s]||'未知';
const label=(title,name,val='',type='text')=>'<label>'+title+'<input type="'+type+'" name="'+name+'" value="'+h(val)+'" autocomplete="off"></label>';
const select=(title,name,options)=>'<label>'+title+'<select name="'+name+'">'+Object.entries(options).map(([k,v])=>'<option value="'+h(k)+'">'+h(v)+'</option>').join('')+'</select></label>';
const button=(text,action,id='',primary=false)=>'<button type="button" data-action="'+action+'" data-id="'+h(id)+'" class="'+(primary?'primary':'')+'">'+text+'</button>';
const ident={unknown:'未确认',configured:'已配置',sent:'已传',matched:'回显匹配',missing:'未回显',mismatch:'不匹配',claimed:'上游口述'};
const stages={create:'创建',lookup:'查询',generation:'生成',delivery:'交付',callback:'回调',auth:'鉴权',network:'网络'};
const who={upstream:'上游反馈',internal:'我方实测',customer:'客户复测'};
const presets={text:'文生视频',image:'图生视频',frames:'首尾帧',multimodal:'全模态参考',edit:'编辑',extend:'延长'};
const refs={image:'sample-image',frames:'sample-pair',multimodal:'sample-mix',edit:'sample-video',extend:'sample-video'};
let access,selected,detail,preview,run,filter='',intent,rev=0;
const allowed=a=>access.allowed_actions?.[selected?.Customer]?.includes(a);
const values=id=>Object.fromEntries(new FormData(el(id)));
const cst=v=>v?Date.parse(v+'+08:00')/1000:0;
const localNow=(length=16)=>new Date(Date.now()+28800000).toISOString().slice(0,length);
function shell(p){
 p.innerHTML='<h2>API 验收与诊断</h2><p id="sdInfo"></p><p role="status" aria-live="polite"></p><div id="sdTools"></div><div class="sd-grid"><aside><article><h3>交付记录</h3><form id="sdSearch">'+['customer','provider','model','alias','status'].map((k,i)=>label(['客户代号','上游','模型','Key 别名','最近结果代码'][i],k)).join('')+'<button>筛选</button>'+button('重置','reset')+'</form><div id="sdRows"></div><div id="sdPage"></div></article></aside><div><div id="sdDelivery">请选择交付记录</div><div id="sdCases"></div><div id="sdCase"></div></div></div>'
}
function grantForm(){
 const customers=Object.keys(access.allowed_actions).filter(k=>access.allowed_actions[k].includes('grant'));
 if(!customers.length)return '';
 return '<details><summary>授权与撤销</summary><form id="sdGrant">'+select('客户代号','Customer',Object.fromEntries(customers.map(c=>[c,c])))+label('登录账号','Actor')+label('当前授权版本，首次为 0','Version',0,'number')+label('截止时间 · 北京','Expires','','datetime-local')+Object.entries({view:'查看',case:'案例',query:'查询',probe:'产物核验',create:'创建',manage:'管理交付',credential:'管理凭据',trace:'查看追踪',export:'导出',network_manage:'网络管理',network_confirm:'网络确认'}).map(([k,v])=>'<label><input type="checkbox" name="Actions" value="'+k+'">'+v+'</label>').join('')+'<button>更新授权</button>'+button('撤销授权','revoke')+'<output></output></form></details>'
}
function versionForm(d={}){
 const names=Object.entries(access.allowed_actions).filter(([,a])=>a.includes('manage')).map(([k])=>k);
 if(!names.length)return '';
 const input=(name,title,v)=>label(title,name,d[name]||v||'');
 return '<details><summary>'+(d.ID?'更换 Key 或线路 · 新增版本':'新增交付')+'</summary><form id="'+(d.ID?'sdReplace':'sdNew')+'">'+(d.ID?'':select('客户代号','Customer',Object.fromEntries(names.map(k=>[k,k])))+input('Alias','Key 别名'))+input('Provider','供应商代号',access.simulation?'simulation':'ark')+input('Account','上游账户引用')+input('Project','项目')+input('Model','模型或接入点')+label('约定并发，0 未核实','Concurrency',d.Concurrency||0,'number')+select('二级标识','Identifier',{unknown:'未确认',server:'服务端注入',gateway:'网关注入',none:'不适用'})+input('Subject','账务主体代号')+input('Pool','资金池代号')+label('外部 Key ID','ExternalRef')+'<label><input name="Verified" type="checkbox">已核实账务归属</label>'+(access.secure_storage?label('模型 Key · 可留空，仅写入','Key','','password'):'<small>安全存储未配置，仅允许无凭据诊断。</small>')+'<button>保存交付</button></form></details>'
}
function evidenceFields(){
 return select('来源','Source',who)+select('阶段','Stage',stages)+label('发生时间 · 北京','Observed',localNow(),'datetime-local')+label('HTTP · 空为未知','HTTP','','number')+select('标识证据','Identifier',ident)+label('错误码','Code')+'<label class="wide">粘贴已脱敏错误，仅提取已知特征<textarea name="Text" maxlength="4096"></textarea></label><output class="wide"></output>'+(access.secure_storage?['RequestID','GatewayID','TaskID','BusinessID'].map(k=>label(k+' · 加密',k)).join(''):'')
}
function structured(text){
 let value={};
 try{value=JSON.parse(text)||{}}catch{/* Unstructured input is summarized locally. */}
 const error=value.error||{};
 let raw=error.code??value.code;
 const msg=typeof error.message==='string'?error.message.toLowerCase():'';
 if(raw==='PermissionDenied'&&/source ip is (not allowed|not in the whitelist)/.test(msg))raw='IPRestriction';
 const code=typeof raw==='string'&&/^[\w.:-]{1,128}$/.test(raw)?raw:(raw!==undefined&&raw!==''||value.error?'UnknownCode':'');
 const terminal=['failed','expired','cancelled'].includes(value.status);
 const taskError=terminal&&['TaskFailed','ContentRejected'].includes(code);
 const status=(taskError||(!value.error&&!code))&&(terminal||['queued','running','succeeded'].includes(value.status))?value.status:'';
 const n=Number(value.http_status??value.http??value.status_code);
 const http=Number.isInteger(n)&&n>=100&&n<600?n:null;
 return {code,status:http>=400?'':status,http}
}
function classify(text,http,code){
 const o=structured(text),t=text.toLowerCase();
 code=code||o.code;http=Number(http)||o.http;
 if(http===429)return '';
 if((!code||code==='AuthenticationError')&&t.includes('authenticationerror')&&t.includes('api key status is not active'))return 'AuthenticationError The API key status is not active';
 if(code||http>=400)return '';
 if(t.trim()==='queued'||o.status==='queued')return 'queued';
 return ''
}
const uses={lookup:'查询与轮询',create:'创建',probe:'产物核验'};
const netState={authorized:'预检通过',dispatch_unknown:'可能已发出，结果待核',response:'已收到响应',verified:'已收到有效响应，业务结果单列',not_sent:'网络授权待核，未发送',rejected:'拒绝',revoked:'已撤销',expired:'已过期',confirmed:'已确认',pending:'待确认',partial:'覆盖不完整',recheck:'重启后待复核'};
function netSummary(x){
 return h([uses[x.Action],x.Environment||x.Env,x.Target,x.Checkpoint,x.Route,x.Mask,x.Revision?'出口 '+x.Revision:'','白名单 v'+x.Policy,netState[x.Decision]||x.Reason].filter(Boolean).join(' · '))
}
function netForms(d){
 if(d.Protocol==='mock-v1')return '<small>本地模拟，未验证网络</small>';
 const scope=()=>select('登记对象','Scope',{monitor:'Monitor 出口授权',customer:'仅客户服务器，不授权 Monitor'})+select('用途','Action',uses)+label('当前修订号','Expected',0,'number');
 return (allowed('network_manage')?'<details><summary>登记新修订</summary><p>仅客户服务器按本次完整名单替换。请重新填写要保留的全部地址，遗漏的地址不再有效。修改 Monitor 出口会保留原客户和网关地址。</p><form id="sdPolicy">'+scope()+label('Monitor 公网 IPv4，仅登记客户时留空','IPs','','password')+label('客户服务器 IPv4，可在出口核实前单独登记','Customers','','password')+label('网关地址，可留空','Gateways','','password')+label('截止时间 · 北京','Expires','','datetime-local')+'<button>提交待确认</button></form></details><details><summary>撤销放行</summary><form id="sdRevoke">'+scope()+'<button>撤销当前修订</button></form></details>':'')+
 (allowed('network_confirm')?'<details><summary>登记上游回执</summary><form id="sdReceipt">'+scope()+'<output aria-live="polite"></output>'+label('回执代号','Receipt')+select('结果','Outcome',{confirmed:'已确认',rejected:'已拒绝'})+'<button>保存回执</button></form></details>':'')
}
function receiptTarget(f){
 const customer=f.Scope.value==='customer';
 if(!selected||networkView?.delivery!==selected.ID||networkView.version!==selected.Version)return null;
 const item=networkView.items.find(x=>x.Action===f.Action.value);
 if(!item)return null;
 const rev=customer?item.CustomerPolicy:item.Policy;
 const entries=(customer?item.CustomerEntries:item.Entries)||[];
 const state=customer?item.CustomerState:item.State;
 const label=customer?'仅客户服务器':'Monitor 出口授权';
 const masks=entries.map(a=>({customer:'客户',gateway:'网关',monitor:'Monitor'})[a.Owner]+' '+a.IP).join('、');
 return {rev,state,description:label+' · '+uses[item.Action]+' · v'+rev+' · '+(netState[state]||'待核实')+' · '+entries.length+' 个地址 · '+masks}
}
function showReceiptTarget(){
 const form=el('sdReceipt');
 if(!form)return;
 const target=receiptTarget(form);
 form.querySelector('output').textContent=target?.rev?target.description:'暂无可核对的修订';
}
function netPanel(d){
 return '<article><h3>网络与白名单</h3><p>仅记录授权，不改变上游配置。按当前客户及交付版本独立核验。</p><div id="sdNet">出口、放行与调用状态待核实</div>'+netForms(d)+'</article>'
}
function showDelivery(){
 const d=selected;
 el('sdDelivery').innerHTML='<article><h3>'+h(d.Customer)+' / '+h(d.Alias)+' · v'+d.Version+'</h3><p>'+h(d.Provider)+' · '+h(d.Origin)+' · '+h(d.Model)+' · '+(d.Paused?'本地暂停，未改变上游':d.HasKey?'凭据 ●●●●':'未存凭据')+'</p><small>项目 '+h(d.Project)+' · 账务'+(d.Verified?'已核实':'待核实')+' · 二级标识 '+h(d.Identifier)+'</small>'+
 (allowed('credential')?button('本地暂停','pause')+versionForm(d):'')+
 (allowed('case')?'<details><summary>新建离线案例</summary><form id="sdOpen">'+label('故障时间 · 北京','Occurred',localNow(),'datetime-local')+label('最后成功 · 北京','LastOK','','datetime-local')+select('操作','Operation',stagesForCase())+label('影响范围代号','Impact','单次请求')+label('期望','Expected','正常生成')+'<button class="primary">建立案例</button></form></details>':'')+'</article>'+netPanel(d)
}
function stagesForCase(){return {create:'创建',lookup:'查询',generation:'生成',delivery:'交付',callback:'回调'}}
function showCase(){
 const k=detail.case
 el('sdCase').innerHTML='<article><h3>案例 '+h(k.ID)+'</h3><p>'+stamp(k.Occurred)+' · '+h(k.Zone)+' · '+h(stages[k.Operation])+' · 原版本 v'+k.Version+' · '+h(k.Impact)+' · 期望 '+h(k.Expected)+'</p><div id="sdEvidence"></div>'+
 (allowed('case')?'<details open><summary>追加证据 · 离线</summary><form id="sdAdd"><div class="wide" id="sdFeedback"></div>'+evidenceFields()+'<button>保存脱敏证据</button></form></details>':'')+
 (allowed('trace')?'<form id="sdTrace">'+label('追踪核查原因代号','Reason')+'<output></output></form>':'')+
 '<h3>测试与复测</h3><div id="sdRuns"></div><div id="sdTimeline"></div>'+
 (access.online&&access.query&&allowed('query')?'<form id="sdExternal">'+label('本案例已授权的任务别名','External')+'<button>查询该任务</button>'+(access.root?'<button value="once">仅执行一次只读 GET，不轮询</button>':'')+'</form>':'')+
 (allowed('case')?'<details><summary>单任务预览</summary><form id="sdSpec">'+select('目的','Mode',{standard:'标准对照',reproduce:'复现',retest:'原条件复测'})+select('场景','Kind',presets)+select('分辨率','Resolution',{'480p':'480p','720p':'720p'})+label('秒','Duration',4,'number')+label('承担方代号','Payer','support')+(access.online?label('获批素材组代号 · 文生视频留空','Asset'):select('模拟返回','Scenario',{success:'成功',failure:'生成失败',reject:'拒绝',ip_denied:'明确 IP 限制',account_overdue:'账户欠费',model_denied:'模型未开通',unknown:'提交超时',limited:'查询限流',create_limited:'创建限流',concurrent:'并发上限',link_expired:'生成成功但链接过期',expired:'过期',cancelled:'取消',missing:'缺少产物',timeout:'持续运行'}))+label('对照操作号','Parent')+'<label><input type="checkbox" name="Audio">音频</label><label><input type="checkbox" name="Authorized">已授权替代素材</label><label><input type="checkbox" name="Partial">网络或网关条件不同</label><button>预览一次</button>'+button('另做一次','another')+'</form><div id="sdPreview"></div></details>':'')+
 '<div id="sdCompare"></div><h3>反馈草稿</h3><div class="wb-row">'+button('给客户','draft','customer')+button('给上游','draft','upstream')+button('复制草稿','copy')+(allowed('export')?button('导出脱敏原稿','export'):'')+'</div><textarea class="wide" id="sdDraft" aria-label="反馈草稿"></textarea></article>';
 updateHistory()
}
function feedbackTarget(){
 const f=el('sdAdd');
 if(!f)return;
 const options={'':'原始案例 v'+detail.case.Version+' · 不关联测试'};
 for(const r of detail.runs||[]){
  if(r.Seq>0&&r.CaseID===detail.case.ID)options[r.ID]='v'+r.Version+' · '+r.ID.slice(0,12)+' · '+status(r.State)
 }
 const old=f.elements.RunID?.value;
 const target=run?.ID in options?run.ID:'';
 const switched=f.dataset.run!==target;
 if(switched){
  f.reset();f.querySelector('output').textContent='';
  f.dataset.run=target;
  f.Observed.step='1';f.Observed.value=localNow(19)
 }
 const box=el('sdFeedback'),html=select('反馈对应版本和测试操作','RunID',options);
 if(!switched&&box.dataset.options===html)return;
 box.dataset.options=html;box.innerHTML=html;
 const chosen=switched?target:old;
 if(!(chosen in options)){
  f.elements.RunID.add(new Option('操作已变更，请重新选择','expired'));f.elements.RunID.value='expired'
 }else f.elements.RunID.value=chosen
}
function updateHistory(){
 feedbackTarget();
 const entries=detail.evidence||[],rs=detail.runs||[];
 el('sdEvidence').innerHTML='<div class="sd-trio">'+Object.entries(who).map(([s,v])=>'<div><b>'+v+'</b><p>'+h(entries.find(e=>e.Source===s)?.Finding||'暂无证据')+'</p></div>').join('')+'</div>'+entries.map(e=>'<div class="sd-proof">v'+e.Version+' · '+(e.RunID?'操作 '+h(e.RunID.slice(0,12)):'原始案例')+' · '+stamp(e.Observed)+' · '+who[e.Source]+' · '+stages[e.Stage]+' · HTTP '+(e.HTTP??'未知')+' · '+h(e.Code)+' · '+ident[e.Identifier]+' · #'+h(e.ID.slice(0,8))+'<br>'+h(e.Finding)+(allowed('trace')?button('按次核查追踪号','trace',e.ID):'')+'</div>').join('');
 el('sdRuns').innerHTML=rs.map(r=>button('v'+r.Version+' · '+status(r.State)+' · '+stamp(r.Created),'run',r.ID)).join('')||'尚未检查';
 const opts=Object.fromEntries(rs.map(r=>[r.ID,'v'+r.Version+' · '+r.ID.slice(0,8)+' · '+status(r.State)]));
 if(rs.length>1&&el('sdPair')?.Before.length!==rs.length)el('sdCompare').innerHTML='<form id="sdPair">'+select('修复前','Before',opts)+select('修复后','After',opts)+'<button>对比</button></form><p id="sdVerdict"></p>'
}
function timeline(d){
 const r=d.run;
 feedbackTarget();
 const s=d.stages;
 const summary=s?['受理 '+s.Acceptance,'查询 '+s.Query,'生成 '+s.Generation,'产物 '+s.Artifact,'交付 '+s.Delivery,s.Customer].map(h).join(' · '):'';
 el('sdTimeline').innerHTML='<p>'+(d.source==='simulation'?'本地模拟':'单任务查询')+' · v'+r.Version+' · '+h(r.ID)+' · '+status(r.State)+(d.expired?' · 结果已过期':'')+' · '+(r.Artifact?'有产物引用':'产物未证实')+'</p><p>'+summary+'</p>'+(d.conclusion?'<p>'+h(d.conclusion)+' · '+h((d.changes||[]).join('、'))+'</p>':'')+(d.network||[]).map(x=>'<p>'+stamp(x.At)+' · '+netSummary(x)+'</p>').join('')+d.steps.map(s=>'<p>'+stamp(s.At)+' · '+h(({probe_lookup:'产物前置 GET',probe:'产物核验 HEAD'})[s.Phase]||s.Phase)+' · '+status(s.Status)+' · '+(s.HTTP?'HTTP '+s.HTTP:s.Status==='not_executed'?'未发送':'无 HTTP 响应')+' · '+h(s.Code)+' · '+h(s.Reason)+' · '+h(ident[s.Identifier]||'')+' · '+s.ElapsedMS+' ms</p>').join('')+(r.Mode==='verify_once'?'<p>单次只读核验 · 不轮询、不重试，实际出口须另核。</p>':(allowed('case')&&r.Mode!=='external'?button('作为对照','parent'):'')+(access.query&&allowed('query')?(titles[r.State]&&['pending_lookup','accepted','running','queued','limited','query_unknown'].includes(r.State)?button('停止本地等待','stop-wait'):['expired','failed','succeeded','cancelled','stopped','wait_timeout','paused','query_error'].includes(r.State)?button('原任务续查','resume')+button('查询已有任务','lookup'):''):'')+(access.query&&access.probe&&allowed('probe')&&r.State==='succeeded'?button('核验产物','probe'):''))
}
let rows=[],networkView=null;
const stale=Symbol('stale');
function clearCase(){
 detail=run=preview=intent=null;
 el('sdCase')?.replaceChildren();
 history.replaceState(null,'','#tab=seedance')
}
function changeDelivery(d){
 networkView=null;
 clearCase();
 selected=d;
 el('sdCases').replaceChildren();
 el('sdDelivery').replaceChildren();
 if(d)showDelivery()
}
function owns(data,delivery=selected){
 return !!delivery&&!!data?.case&&data.case.Delivery===delivery.ID&&data.delivery?.ID===delivery.ID&&data.delivery.Customer===delivery.Customer
}
function requireCase(){
 const id=new URLSearchParams(location.hash.slice(1)).get('case');
 if(!owns(detail)||id!==detail.case.ID)throw Error('案例与当前交付不一致，请重新选择案例');
 return {Delivery:selected.ID,CaseID:id}
}
function setCase(data){
 if(!owns(data))throw Error('案例不属于当前交付');
 detail=data;run=data.runs?.[0]||null;intent=preview=null;
 history.replaceState(null,'','#tab=seedance&case='+data.case.ID);
 showCase()
}
async function render(ctx){
 const {api,pane,current,message}=ctx;
 const v=rev;
 const auth=await api('access');if(!current()||v!==rev)return;
 if(!el('sdRows')||JSON.stringify(auth.allowed_actions)!==JSON.stringify(access?.allowed_actions)){
  access=auth;selected=detail=run=preview=intent=null;shell(pane);el('sdTools').innerHTML=versionForm()+grantForm()
 }
 bind(ctx);access=auth;el('sdInfo').textContent=auth.environment+' · '+(auth.simulation?'仅本地模拟，零真实消费':auth.online?'方舟直连 · 仅获批任务可执行，创建可能产生费用':auth.enabled?'离线诊断，真实调用关闭':'功能已关闭，仅可查获授权历史')+' · 北京时间';
 const data=await api('deliveries?'+filter);if(!current()||rev!==v)return;
 rows=data.items||[];
 el('sdRows').innerHTML=rows.map(d=>'<button class="line" data-action="select" data-id="'+h(d.ID)+'">'+h(d.Customer)+' / '+h(d.Alias)+' v'+d.Version+'<br><small>'+h(d.Model)+' · '+status(d.LastState)+' · '+stamp(d.LastCheck)+'</small></button>').join('')||'暂无匹配记录或客户授权';
 el('sdPage').innerHTML=(filter.includes('cursor=')?button('首页','first'):'')+(rows.length===20?button('下一页','next'):'');
 const deep=new URLSearchParams(location.hash.slice(1)).get('case');
 if(deep&&detail?.case.ID!==deep&&/^[a-f0-9]{32}$/.test(deep)){const loaded=await api('cases/'+deep);if(!current()||rev!==v)return;if(loaded.case.ID!==deep)return;
  changeDelivery(rows.find(d=>d.ID===loaded.case.Delivery)||loaded.delivery);setCase(loaded)}
 if(detail&&!deep)clearCase();
 if(selected){
  const d=selected;
  const updated=rows.find(x=>x.ID===d.ID);
  if(updated&&updated.Version!==d.Version){changeDelivery(updated);refresh(true);return}
  const net=await api('deliveries/'+d.ID+'/network');if(!current()||v!==rev||d!==selected)return;
  if(net.delivery!==d.ID||net.version!==d.Version){changeDelivery(null);throw Error('交付版本已变化，请重新选择')}
  networkView=net;showReceiptTarget();
  el('sdNet').innerHTML=net.items.map(x=>'<p><b>'+h(uses[x.Action])+'</b> · 出口证明 '+(x.Proof?'已核实':'未知')+' · 上游放行 '+(x.Allowed?'已确认':h(netState[x.State]||'待核实'))+' · 接口鉴权 '+(x.Verified?'已验证':'未验证')+' · 上游所见出口 IPv4 '+(x.UpstreamIPVerified?'已核实':'待核实')+'<br>'+netSummary(x)+(x.CustomerPolicy?'<br>客户已有白名单 v'+x.CustomerPolicy+' · '+h(netState[x.CustomerState]||'待核实')+' · '+h((x.CustomerEntries||[]).map(v=>v.IP).join('、'))+' · 截止 '+stamp(x.CustomerExpires)+' · 不授权 Monitor':'')+'<br>出口核实 '+stamp(x.Observed)+' · 上游确认 '+stamp(x.Confirmed)+' · 失效 '+stamp(x.Expires)+(x.Entries?.length?'<br>登记范围 '+x.Entries.map(v=>h(({monitor:'Monitor',gateway:'网关',customer:'客户'})[v.Owner]+' '+v.IP)).join('、'):'')+'</p>').join('');
  const list=await api('cases?delivery='+selected.ID);if(!current()||rev!==v)return;
  el('sdCases').innerHTML=(list.items||[]).map(k=>button(stamp(k.Occurred)+' · '+h(k.ID.slice(0,8)),'case',k.ID)).join('')||'暂无案例'
 }
 if(detail){const d=await api('cases/'+detail.case.ID);if(!current()||rev!==v||!owns(d)||d.case.ID!==detail.case.ID)return;detail=d;updateHistory()}
 if(run){const d=await api('runs/'+run.ID);if(!current()||rev!==v||!owns(detail)||d.run.CaseID!==detail.case.ID||d.run.ID!==run.ID)return;run=d.run;timeline(d)}
 message('本地记录更新于 '+stamp(data.as_of))
}
function bind({pane,api,message,refresh,current}){
 pane.oninput=e=>{
  const f=e.target.form;
  if(f?.id==='sdReceipt')showReceiptTarget();
  if(f?.id==='sdAdd'){
   const o=structured(f.Text.value),http=f.HTTP.value||o.http,code=f.Code.value||o.code;
   f.querySelector('output').textContent='清洗预览 · '+[http,code,f.Stage.value==='callback'&&Number(http)>=200&&Number(http)<300&&code&&!['OK','Success'].includes(code)?'业务状态异常或未知，送达未证实':classify(f.Text.value,http,code)||(Number(http)>=400||f.Identifier.value==='mismatch'?'':o.status)].filter(Boolean).join(' · ')
  }
  if(f?.id==='sdSpec'){rev++;preview=null;el('sdPreview').replaceChildren()}
 };
 async function perform(f,a,id){
  if(!current())return;
  const ticket=++rev;
  const check=()=>{if(!current()||ticket!==rev)throw stale};
  const post=async(p,body)=>{
   check();
   let result;
   try{result=await api(p,body,()=>ticket===rev&&current())}catch(e){check();throw e}
   check();
   return result
  };
  const needsCase=['sdAdd','sdExternal','sdSpec','sdPair'].includes(f?.id)||['another','parent','confirm','run','resume','stop-wait','lookup','probe','trace','draft','copy','export'].includes(a);
  const scope=needsCase?requireCase():null;
  const cid=scope?.CaseID,base='cases/'+cid+'/';
  if(['resume','stop-wait','lookup','probe','parent'].includes(a)&&run?.CaseID!==cid)throw Error('操作与案例不一致');
  if(a==='revoke')f=el('sdGrant');
  if(f){const x=values(f.id);
   if(['sdPolicy','sdRevoke','sdReceipt'].includes(f.id)){
    const d=selected,body={Action:x.Action,Expected:Number(x.Expected),Version:d.Version,CustomerOnly:x.Scope==='customer'};
    let path='deliveries/'+d.ID+'/ip-policies';
    if(f.id==='sdPolicy'){
     const ips=(text,Owner)=>text.trim().split(/[\s,，]+/).filter(Boolean).map(IP=>({IP,Owner}));
     body.Addresses=[...ips(x.IPs,'monitor'),...ips(x.Customers,'customer'),...ips(x.Gateways,'gateway')];
     if(body.CustomerOnly&&(!x.Customers.trim()||x.IPs.trim()||x.Gateways.trim()))throw Error('仅登记客户时只填写客户服务器地址')
     if(!body.CustomerOnly&&!x.IPs.trim())throw Error('登记 Monitor 出口需填写 Monitor 地址，客户已有地址请选仅客户服务器')
     body.Expires=cst(x.Expires);f.reset()
    }else{
     const confirm=f.id==='sdReceipt';
     if(confirm){
      const target=receiptTarget(f);
      if(!target?.rev||target.rev!==body.Expected||body.CustomerOnly&&target.state!=='pending')throw Error('请核对当前修订号和地址集合后登记回执');
      body.Outcome=x.Outcome;body.Receipt=x.Receipt
     }
     path+='/'+body.Expected+(confirm?'/confirm':'/revoke')
    }
    await post(path,body);f.reset();preview=null;el('sdPreview')?.replaceChildren()
   }
   if(f.id==='sdGrant'){
    const Actions=a==='revoke'?[]:new FormData(f).getAll('Actions');
    if(!Actions.includes('view')&&a!=='revoke')throw Error('请选择查看权限。撤销请使用单独按钮');
    const result=await post('grants',{...x,Version:+x.Version,Actions,Expires:a==='revoke'?0:cst(x.Expires)});
    f.Version.value=result.version;f.querySelector('output').textContent='已更新至 v'+result.version
   }
   if(f.id==='sdSearch'){filter=new URLSearchParams(x).toString()}
   if(['sdNew','sdReplace'].includes(f.id)){
    const replace=f.id==='sdReplace';if(replace)Object.assign(x,{Customer:selected.Customer,Alias:selected.Alias,Version:selected.Version});
    x.Verified=!!x.Verified;x.Concurrency=+x.Concurrency;if(f.Key)f.Key.value='';
    const path='deliveries'+(replace?'/'+selected.ID+'/versions':'');
    changeDelivery(null);
    const saved=await post(path,x);
    changeDelivery(saved);f.reset()
   }
   if(f.id==='sdOpen'){clearCase();const k=await post('cases',{...x,Delivery:selected.ID,Version:selected.Version,Zone:'Asia/Shanghai',Occurred:cst(x.Occurred),LastOK:cst(x.LastOK)});a='case';id=k.id}
   if(f.id==='sdExternal'){const d=await post(base+'lookup',{External:x.External,VerifyOnce:a==="once",Delivery:scope.Delivery,Version:detail.case.Version});a='run';id=d.id}
   if(f.id==='sdAdd'){
    const target=detail.runs?.find(r=>r.ID===x.RunID&&r.CaseID===cid&&r.Seq>0);
    if(x.RunID&&!target)throw Error('反馈操作已变更，请重新选择');
    const o=structured(x.Text);x.Code=x.Code||o.code;x.HTTP=x.HTTP||o.http;x.TaskStatus=o.status;x.Text=classify(x.Text,x.HTTP,x.Code);if(!x.Code&&x.Text.startsWith('Authentication'))x.Code='AuthenticationError';x.Observed=cst(x.Observed);x.Version=target?.Version||detail.case.Version;
    x.HTTP=x.HTTP?+x.HTTP:null;
    await post(base+'evidence',{...x,Delivery:scope.Delivery});
    f.reset();f.elements.RunID.value=x.RunID;f.Observed.value=localNow(19);f.querySelector('output').textContent=''
   }
   if(f.id==='sdSpec'){
    x.Duration=+x.Duration;x.Partial=!!x.Partial;x.Authorized=!!x.Authorized;x.Audio=!!x.Audio;if(access.online)x.Scenario='live';else x.Asset=refs[x.Kind]||'';
    intent=intent||'';
    const next=await post(base+'preview',{Delivery:scope.Delivery,After:intent,Version:selected.Version,Spec:x});
    if(next.target.ID!==scope.Delivery||next.run.CaseID!==cid)throw Error('预览不属于当前案例');
    preview=next;
    const p=preview,t=p.target;el('sdPreview').innerHTML=(p.network?.length?p.network.map(netSummary).join('<br>'):'本地模拟，未验证网络')+'<p>'+h(t.Customer)+' / '+h(t.Alias)+' v'+t.Version+' · '+h(t.Origin)+' · '+h(t.Model)+' · '+h(x.Kind)+' '+h(x.Resolution)+' '+x.Duration+' 秒 × 1 · '+h(x.Payer)+' · '+h(p.quote)+' 上限 '+p.upper+' / 剩余 '+p.remaining+' / 日预算 '+p.budget+' · '+stamp(p.run.Expires)+' 过期 · 变化 '+h(p.changes?.join('、')||'无')+'</p>'+(p.can_confirm?button(access.online?'确认一次付费创建':'确认一次模拟创建','confirm','',true):'未开放执行，请核对授权、版本、执行开关及预算。')
   }
   if(f.id==='sdPair'){const d=await post(base+'compare',x);el('sdVerdict').textContent=status(d.before.State)+' → '+status(d.after.State)+' · '+(d.changes||[]).join('、')+' · '+d.conclusion}
  }
  if(a==='reset'){filter='';el('sdSearch').reset()}
  if(a==='first'||a==='next'){const q=new URLSearchParams(filter);q.delete('cursor');q.delete('before');if(a==='next'){const d=rows.at(-1);q.set('cursor',d.ID);q.set('before',d.Created)}filter=q.toString()}
  if(a==='select')changeDelivery(rows.find(d=>d.ID===id));
  if(a==='pause'){await post('deliveries/'+selected.ID+'/pause',{Version:selected.Version,Reason:'人工暂停'});selected.Paused=true;showDelivery()}
  if(a==='case'){
   clearCase();
   const loaded=await post('cases/'+id);
   if(loaded.case.ID!==id)throw Error('案例编号不一致');
   setCase(loaded)
  }
  if(a==='another'){intent=preview?.run.ID||detail?.runs?.[0]?.ID||run?.ID||'';preview=null;if(!intent)throw new Error('请先选择原操作或预览首次任务');el('sdPreview').textContent='已选择新意图，请重新预览'}
  if(a==='parent'){
   const form=el('sdSpec'),original=JSON.parse(run.Summary);
   for(const k of ['Kind','Duration','Resolution','Payer','Scenario','Asset'])if(form.elements[k])form.elements[k].value=original[k]||'';
   for(const k of ['Partial','Audio','Authorized'])form.elements[k].checked=original[k];
   form.Parent.value=run.ID;form.Mode.value='retest';form.parentElement.open=true;
   preview=null;el('sdPreview').textContent='已载入原条件。请点另做一次，再预览确认。'
  }
  if(a==='confirm'&&preview){
   const p=preview;preview=null;
   if(p.run.CaseID!==cid||p.target.ID!==scope.Delivery||p.run.Version!==selected.Version)throw Error('请重新预览');
   const d=await post('runs/'+p.run.ID+'/confirm',{...scope,Digest:p.digest,Nonce:p.nonce,Version:p.run.Version,Consent:true});el('sdPreview').textContent=status(d.status);a='run';id=d.id
  }
  if(a==='run')run={ID:id,CaseID:cid};
  if(['resume','stop-wait','probe','lookup'].includes(a))await post(a==='lookup'?base+'lookup':'runs/'+run.ID+'/'+a,{...(a==='lookup'?{Run:run.ID}:{CaseID:cid}),Version:run.Version,Seq:run.Seq});
  if(a==='trace'){
   const f=el('sdTrace'),o=f.querySelector('output');
   o.textContent='';
   const v=await post(base+'trace',{Reason:f.Reason.value,Evidence:id,Version:detail.evidence.find(e=>e.ID===id)?.Version});
   o.textContent=['业务','网关','方舟','任务'].map((s,i)=>s+' '+(v.references[i]||'无')).join(' · ');
   setTimeout(()=>o.textContent='',15000)
  }
  if(a==='draft'){const d=await post(base+'report',{Delivery:scope.Delivery,Audience:id});el('sdDraft').value=d.draft;el('sdDraft').dataset.audience=id}
  if(a==='copy')await navigator.clipboard.writeText(el('sdDraft').value);
  if(a==='export'){
   const res=await fetch('/seedance/'+base+'report',{method:'POST',headers:{'Content-Type':'application/json','X-Monitor-CSRF':access.csrf},body:JSON.stringify({Delivery:scope.Delivery,Audience:el('sdDraft').dataset.audience||'customer',Export:true})});
   if(!res.ok)throw Error('导出未授权');const link=document.createElement('a');const blob=await res.blob();check();requireCase();link.href=URL.createObjectURL(blob);link.download='seedance-report.txt';link.click();setTimeout(()=>URL.revokeObjectURL(link.href),1000)
  }
  check();refresh(true)
 }
 pane.onsubmit=e=>{e.preventDefault();perform(e.target,e.submitter?.value==="once"?"once":undefined).catch(e=>{if(e!==stale&&current())message(e.message)})};
 pane.onclick=e=>{const b=e.target.closest('[data-action]');if(b)perform(null,b.dataset.action,b.dataset.id).catch(e=>{if(e!==stale&&current())message(e.message)})}
}
register('seedance',render);
})();
