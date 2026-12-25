'use strict';
(() => {
 const el=id=>document.getElementById(id), state=el('publication-state');
 const source=el('publication-source'),agency=el('publication-agency'),org=el('publication-org'),principal=el('publication-principal'),purpose=el('publication-purpose');
 let active=true,busy=true,preview=null,review=null,createCommand=null,pending=null,dailyJob='',sources=[],pages={agency:'',org:'',principal:''};
 const ids=['source','agency','org','principal','purpose','alias','consent','until','reason','trial','cost-evidence','policy-acceptance','inference-consent','monthly-consent','daily-basis','daily-snapshot','daily-cost-consent','daily-basis-consent'];
 const actions=['verify','approve','reject','publish','withdraw'];
 const resetPreview=()=>{preview=null;createCommand=null;el('publication-preview-result').hidden=true;el('publication-preview-text').textContent='';};
 const resetReview=()=>{review=null;el('publication-review-result').hidden=true;for(const id of ['review-text','review-context','internal-evidence','decisions','evidence','action-reason']){el('publication-'+id).textContent='';el('publication-'+id).value='';}};
 const clearDaily=()=>{dailyJob='';el('publication-daily-snapshot').value='';el('publication-daily-state').textContent='请生成组织日报；未知成本保留待核。';};
 const clearEvidence=()=>{clearDaily();for(const id of ['alias','consent','reason','trial','cost-evidence','policy-acceptance','inference-consent','monthly-consent','until','daily-cost-consent','daily-basis-consent'])el('publication-'+id).value='';};
 function controls(){
  el('publication-estimate-fields').hidden=purpose.value!=='estimate';
  el('publication-daily-fields').hidden=purpose.value!=='daily';
  el('publication-daily-build').disabled=busy||!active||!!pending||purpose.value!=='daily'||!source.value||!agency.value||!org.value;
  for(const id of ids)el('publication-'+id).disabled=busy||!active||!!pending;
  el('publication-preview').disabled=busy||!active||!!pending||!source.value||!agency.value||!org.value||!principal.value;
  el('publication-create').disabled=busy||!active||!!pending||!preview;
  el('publication-retry').hidden=!pending;el('publication-retry').disabled=busy||!active;
  el('publication-read').disabled=busy||!active;el('publication-review-id').disabled=busy||!active;
  for(const id of ['evidence','action-reason'])el('publication-'+id).disabled=busy||!active;
  for(const type of ['agency','org','principal']){el('publication-more-'+type).hidden=!pages[type];el('publication-more-'+type).disabled=busy||!active;}
  const caps=BigInt(review?.actions||'0'), separate=review&&review.author_person!==review.viewer_person, current=review&&review.current_revision===review.expected_revision, decided=review?.decisions||[];
  for(const action of actions){
   const permitted=action==='verify'?(caps&8n)!==0n&&separate:action==='approve'||action==='reject'?(caps&16n)!==0n&&separate:(caps&32n)!==0n;
   const valid=review?.review_context?.valid===true;
   const ready=action==='withdraw'?BigInt(review?.current_revision||'0')>0n:(action==='reject'||valid)&&current&&!decided.includes('reject')&&(action!=='approve'||decided.includes('verify'))&&(action!=='publish'||decided.includes('approve'));
   el('publication-'+action).disabled=busy||!active||!!pending||!review||!permitted||!ready;
  }
 }
 async function write(path,body,key){
  if(pending)throw Error('尚有结果待查的原请求');
  pending={path,body,key:key||crypto.randomUUID()};
  try{const out=await request(pending.path,pending.body,pending.key);pending=null;return out;}
  catch(e){if(e.status&&e.status<500)pending=null;throw e;}
 }
 async function request(path,body,key){
  const csrf=document.cookie.split('; ').find(c=>c.startsWith('__Host-monitor_referral_csrf='))?.split('=')[1]||'';
  const response=await fetch('/api/referral/v1'+path,{method:body?'POST':'GET',credentials:'same-origin',cache:'no-store',headers:body?{'Content-Type':'application/json','Idempotency-Key':key||'preview','X-Referral-CSRF':csrf}:{},body:body?JSON.stringify(body):undefined});
  const data=await response.json();if(!response.ok)throw Object.assign(Error(data.error||'操作未完成，请核对任务及授权'),{status:response.status});return data;
 }
 function option(select,value,text){const n=document.createElement('option');n.value=value;n.textContent=text;select.append(n);}
 function filterSources(){
  const previous=source.value;
  source.replaceChildren();
  const allowed=sources.filter(s=>s.can_import&&s.agency_id===agency.value&&s.version&&(s.daily===true)===(purpose.value==='daily'));
  for(const row of allowed)option(source,row.source_ref,row.month+' · '+row.agency_name+' · '+row.version);
  if(allowed.some(row=>row.source_ref===previous))source.value=previous;
  if(previous&&source.value!==previous)clearEvidence();
 }
 async function directory(type,append=false){
  const select=type==='agency'?agency:type==='org'?org:principal;
  if(!append){select.replaceChildren();pages[type]='';}
  if(type!=='agency'&&!agency.value)return;
  const path=type==='agency'?'/agencies': '/agencies/'+encodeURIComponent(agency.value)+(type==='org'?'/organizations':'/accounts');
  const data=await request(path+'?limit=25'+(append?'&after='+encodeURIComponent(pages[type]):''));
  if(!active)return;
  for(const row of data.items)if(type==='principal'?row.enabled:!row.deleted)option(select,type==='org'?row.organization_id:row.id,type==='principal'?row.login:row.name);
  pages[type]=data.next||'';
 }
 async function act(fn){
  if(busy||!active)return;busy=true;controls();
  try{await fn();}catch(e){if(active){resetPreview();resetReview();state.textContent=e.message+'；结果不明时请按原审核编号核查，不要新建重复版本。';}}
  finally{busy=false;controls();}
 }
 function stamp(value){
  if(typeof value!=='string'||!/^[1-9][0-9]*$/.test(value)||BigInt(value)>253402300799n)throw Error('时间待核对');
  return new Date(Number(value)*1000).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false});
 }
 function display(item){
  let text=item.alias+' · '+item.month+' · '+(item.basis==='fixed-close'?'对账定稿':'当前试算，可能调整')+' · '+item.from+' 至 '+item.until+'（不含）';
  if(item.basis==='current-calculation'){
   const observed=stamp(item.as_of),from=Date.parse(item.month+'-01T00:00:00+08:00')/1000;
   if(!Number.isFinite(from)||BigInt(item.as_of)<BigInt(from))throw Error('计算时间早于来源月，待核对');
   text+=' · 计算于 '+observed+'（北京时间；不代表已覆盖整月）';
  }
  else if(item.basis!=='fixed-close'||item.as_of)throw Error('来源版本待核对');
  if(item.monthly!==undefined){
   const m=item.monthly,amount=v=>v===null?'待核':'¥'+(BigInt(v)<0n?'-':'')+(BigInt(v)<0n?-BigInt(v):BigInt(v))/1000000n+'.'+((BigInt(v)<0n?-BigInt(v):BigInt(v))%1000000n).toString().padStart(6,'0');
   text+=' · 月收入 '+amount(m.revenue_micro)+' · 成本 '+amount(m.cost_micro)+' · 毛利 '+amount(m.profit_micro)+' · '+({allocated:'账单分摊',estimated:'含暂估',pending:'成本待核'}[m.cost_status]||'状态待核')+' · '+(m.method==='profit'?'正毛利':'消费收入')+'分成 '+(BigInt(m.rate_bps)/100n)+'.'+(BigInt(m.rate_bps)%100n).toString().padStart(2,'0')+'% · 预计分成 '+(item.estimate_fen===undefined?'待核':'¥'+(BigInt(item.estimate_fen)/100n)+'.'+(BigInt(item.estimate_fen)%100n).toString().padStart(2,'0'))+'（非应付）';
  }else if(item.days!==undefined){
   if(!Array.isArray(item.days)||!item.days.length||item.days.length>31)throw Error('日报内容待核对');
   const money=v=>{if(v===null)return '待核';if(typeof v!=='string'||!/^(-?(0|[1-9][0-9]*))$/.test(v)||v==='-0')throw Error('日报金额待核对');const n=BigInt(v),a=n<0n?-n:n;return(n<0n?'-':'')+'¥'+(a/1000000n)+'.'+(a%1000000n).toString().padStart(6,'0');};
   text+=' · 组织日报 '+item.days.map(d=>d.day+'：收入 '+money(d.revenue_micro)+'（'+d.revenue_status+'），成本 '+money(d.cost_micro)+'（'+d.cost_status+'）').join('；');
  }else if(item.estimate_fen!==undefined){const n=BigInt(item.estimate_fen);text+=' · 预计收益 ¥'+(n/100n)+'.'+(n%100n).toString().padStart(2,'0')+'（非结算单/应付，不披露利润和比例）';}
  else if(item.usage_micro!==undefined){const n=BigInt(item.usage_micro),abs=n<0n?-n:n;text+=' · 消费 '+(n<0n?'-':'')+'¥'+(abs/1000000n)+'.'+(abs%1000000n).toString().padStart(6,'0');}else{text+=' · 名单，不披露消费金额';}
  return text+' · '+item.coverage;
 }
 async function readReview(){
  const id=el('publication-review-id').value;resetReview();controls();
  const data=await request('/reviews/'+encodeURIComponent(id));if(!active||id!==el('publication-review-id').value)return;
  const c=data.review_context,purposes={roster:'客户名单（无金额）',usage:'客户消费',estimate:'预计收益（非应付）',daily:'组织日报（收入及获准成本）'};
  if(data.review_id!==id||!c||typeof c.valid!=='boolean'||!c.agency_name||!c.recipient_login||!data.agency_id||!data.principal_id||!purposes[data.purpose]||!data.consent_ref||data.month!==data.item?.month)throw Error('审核收件人及用途待核对');
  const from=stamp(c.valid_from),until=stamp(c.valid_until);if(BigInt(c.valid_until)<=BigInt(c.valid_from))throw Error('授权期间待核对');
  const text=display(data.item);
  el('publication-review-context').textContent='代理：'+c.agency_name+'（'+data.agency_id+'）；实际接收账号：'+c.recipient_login+'（'+data.principal_id+'）；客户：'+data.item.alias+'；月份：'+data.month+'；用途：'+purposes[data.purpose]+'；授权：'+from+' 至 '+until+'（北京时间，不含结束时点）；同意凭证：'+data.consent_ref+'。'+(c.valid?'当前依赖有效；提交时仍会重验。':'授权已过期或依赖变化，不可核验、批准或发布。');
  review=data;el('publication-review-text').textContent=text;
  const evidence=data.estimate_evidence;
  el('publication-internal-evidence').textContent=evidence?'仅内部核验：试算 '+evidence.trial_id+'；成本 '+evidence.cost_evidence_ref+'；政策 '+evidence.policy_acceptance_ref+'；反推同意 '+evidence.inference_consent_ref+(data.monthly_consent_ref?'；月度完整视图 '+data.monthly_consent_ref:''):'';
  if(data.daily_evidence){const d=data.daily_evidence;el('publication-internal-evidence').textContent='仅内部核验：日报 '+d.snapshot_id+'；成本披露 '+d.cost_consent_ref+'；成本口径 '+d.basis_consent_ref;}
  el('publication-decisions').textContent='审核状态：'+(data.decisions.length?data.decisions.join(' / '):'待独立核验')+'；当前集合版本 '+data.current_revision+'，提请基线 '+data.expected_revision;
  el('publication-review-result').hidden=false;
 }
 for(const id of ids)el('publication-'+id).addEventListener(['alias','consent','reason','trial','cost-evidence','policy-acceptance','inference-consent','monthly-consent','daily-cost-consent','daily-basis-consent'].includes(id)?'input':'change',()=>{if(!busy){resetPreview();resetReview();if(['source','agency','org','principal'].includes(id))clearEvidence();if(id==='purpose'){clearDaily();filterSources();}if(id==='daily-basis')clearDaily();controls();}});
 el('publication-daily-build').addEventListener('click',()=>act(async()=>{
  if(purpose.value!=='daily')return;resetPreview();resetReview();
  if(!dailyJob){const out=await write('/daily-calculations',{source_ref:source.value,organization_id:org.value,cost_basis:el('publication-daily-basis').value,reason:el('publication-reason').value});if(!active)return;dailyJob=out.job_id;}
  const path='/import-sources/'+encodeURIComponent(source.value)+'/agencies/'+encodeURIComponent(agency.value)+'/organizations/'+encodeURIComponent(org.value)+'/daily-calculations/'+encodeURIComponent(dailyJob);
  const out=await request(path);if(!active)return;
  el('publication-daily-state').textContent='任务：'+out.state+(out.status?'；归集：'+out.status:'')+(out.reason?'；'+out.reason:'');
  if(out.state==='accepted'&&out.status==='ready'&&/^[a-f0-9]{32}$/.test(out.snapshot_id)){el('publication-daily-snapshot').value=out.snapshot_id;el('publication-alias').value=out.organization_name;state.textContent='已保存组织日报；请核对成本口径及披露凭证，再预览。';}
  else{el('publication-daily-snapshot').value='';state.textContent='任务已记录，再次点击读取进度；未就绪不得发布。';}
 }));
 agency.addEventListener('change',()=>act(async()=>{resetPreview();resetReview();filterSources();await directory('org');await directory('principal');}));
 el('publication-review-id').addEventListener('input',()=>{if(!busy){resetReview();controls();}});
 for(const type of ['agency','org','principal'])el('publication-more-'+type).addEventListener('click',()=>act(()=>directory(type,true)));
 el('publication-preview-form').addEventListener('submit',event=>{
  event.preventDefault();if(pending)return;act(async()=>{
   resetPreview();resetReview();
   const status=await request('/import-sources/'+encodeURIComponent(source.value)+'/agencies/'+encodeURIComponent(agency.value)+'/organizations/'+encodeURIComponent(org.value)+'/publications?purpose='+encodeURIComponent(purpose.value));
   const until=Math.floor(new Date(el('publication-until').value).getTime()/1000);if(!Number.isSafeInteger(until))throw Error('请明确授权到期时间');
   const body={source_ref:source.value,organization_id:org.value,principal_id:principal.value,purpose:purpose.value,alias:el('publication-alias').value,consent_ref:el('publication-consent').value,valid_from:String(Math.floor(Date.now()/1000)-1),valid_until:String(until),expected_revision:status.revision,reason:el('publication-reason').value,preview_ref:''};
   if(purpose.value==='estimate'){
    Object.assign(body,{trial_id:el('publication-trial').value,cost_evidence_ref:el('publication-cost-evidence').value,policy_acceptance_ref:el('publication-policy-acceptance').value,inference_consent_ref:el('publication-inference-consent').value});
    if(el('publication-monthly-consent').value.trim())body.monthly_consent_ref=el('publication-monthly-consent').value;
    if(!/^[a-f0-9]{32}$/.test(body.trial_id)||!body.cost_evidence_ref.trim()||!body.policy_acceptance_ref.trim()||!body.inference_consent_ref.trim())throw Error('收益须有固定试算、成本核证、政策签收和反推同意凭证');
   }
   if(purpose.value==='daily'){
    Object.assign(body,{daily_snapshot_id:el('publication-daily-snapshot').value,daily_cost_consent_ref:el('publication-daily-cost-consent').value,daily_basis_consent_ref:el('publication-daily-basis-consent').value});
    if(!/^[a-f0-9]{32}$/.test(body.daily_snapshot_id)||!body.daily_cost_consent_ref.trim()||!body.daily_basis_consent_ref.trim())throw Error('须先保存组织日报并填写具名成本披露与成本口径同意凭证');
   }
   const data=await request('/editions/preview',body);if(!active)return;preview={body,hash:data.preview_ref};
   el('publication-preview-text').textContent=display(data.item);el('publication-preview-result').hidden=false;state.textContent='仅预览，未发布。确认具名受众和字段后提请独立审批。';
  });
 });
 el('publication-create').addEventListener('click',()=>{if(!preview)return;act(async()=>{
  createCommand||={key:crypto.randomUUID(),body:{...preview.body,preview_ref:preview.hash}};
  const out=await write('/reviews',createCommand.body,createCommand.key);if(!active)return;
  el('publication-review-id').value=out.review_id;state.textContent='审核版本已保存，请另一自然人核验与批准。';resetPreview();await readReview();
 });});
 el('publication-review-form').addEventListener('submit',event=>{event.preventDefault();act(readReview);});
 for(const action of actions)el('publication-'+action).addEventListener('click',()=>{if(!review)return;act(async()=>{
  const reason=el('publication-action-reason').value,evidence=el('publication-evidence').value;
  if(!reason.trim()||(action!=='publish'&&action!=='withdraw'&&!evidence.trim()))throw Error('请填写操作原因及所需核验凭证');
  let path='/reviews/'+encodeURIComponent(review.review_id)+'/'+action,body={reason,evidence_ref:evidence};
  if(action==='publish'){path='/editions/publish';body={review_id:review.review_id,reason};}
  if(action==='withdraw'){path='/editions/withdraw';body={agency_id:review.agency_id,organization_id:review.organization_id,month:review.month,purpose:review.purpose,expected_revision:review.current_revision,reason};}
  await write(path,body);if(!active)return;state.textContent=action==='withdraw'?'已撤回。旧链接不能恢复，重发需新审批。':'操作已保存。';await readReview();
 });});
 el('publication-retry').addEventListener('click',()=>{if(!pending)return;act(async()=>{
  const saved=pending;const out=await request(saved.path,saved.body,saved.key);if(!active)return;pending=null;
  if(out.review_id)el('publication-review-id').value=out.review_id;
  if(out.job_id&&saved.path==='/daily-calculations')dailyJob=out.job_id;
  state.textContent='原请求结果已查证；没有新建命令。';if(el('publication-review-id').value)await readReview();
 });});
 window.addEventListener('pagehide',()=>{active=false;pending=null;resetPreview();resetReview();for(const id of ids)el('publication-'+id).value='';for(const s of [source,agency,org,principal])s.replaceChildren();for(const id of ['review-id','evidence','action-reason'])el('publication-'+id).value='';controls();});
 window.addEventListener('pageshow',event=>{if(event.persisted)location.reload();});
 (async()=>{try{
  const catalog=await request('/import-sources');if(!active)return;
  sources=catalog.items;
  await directory('agency');filterSources();await directory('org');await directory('principal');
  if(active)state.textContent=source.value?'请选择具体账号、字段和有效期；预览后核对再发布。':'暂无具名获准来源，不能推断允许披露。';
 }catch(e){if(active)state.textContent=e.message;}finally{busy=false;controls();}})();
})();
