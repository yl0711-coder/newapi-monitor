'use strict';
(() => {
 const el = id => document.getElementById(id), state = el('consumption-state');
 const source = el('consumption-source'), agency = el('consumption-agency'), org = el('consumption-org');
 let busy = true, active = true, nextAgency = '', nextOrg = '', sources = [], reviewed = false, trial = null, command = null;
 function filterSources(){
  source.replaceChildren();
  for(const s of sources.filter(s=>s.agency_id===agency.value&&s.version&&s.daily!==true))option(source,s.source_ref,s.month+' · '+s.agency_name+' · '+s.version);
 }
 const clearTrialNumbers = () => { el('trial-result').hidden = true; for (const id of ['status','rule','quality','cost','profit','commission','retained','reference']) el('trial-' + id).textContent = ''; };
 const hideConsumption = () => { el('consumption-result').hidden = true; for (const id of ['period','coverage','usage','subscription']) el('consumption-' + id).textContent = ''; };
 const resetTrial = () => { trial = null; command = null; clearTrialNumbers(); el('trial-state').textContent = ''; };
 const clear = () => { reviewed = false; resetTrial(); el('trial-reason').value = ''; el('trial-cost-basis').value = ''; hideConsumption(); controls(); };
 const controls = () => {
  for (const e of [source,agency,org,el('consumption-agency-more'),el('consumption-org-more')]) e.disabled = busy || !active;
  el('consumption-load').disabled = busy || !active || !source.value || !agency.value || !org.value;
  el('consumption-agency-more').hidden = !nextAgency; el('consumption-org-more').hidden = !nextOrg;
  const canTrial = reviewed && sources.find(s => s.source_ref === source.value)?.can_import === true;
  el('trial-controls').hidden = !canTrial;
  for(const id of ['trial-cost-basis','trial-reason']) el(id).disabled = busy || !active || !canTrial;
  el('trial-submit').disabled = busy || !active || !canTrial || !el('trial-cost-basis').value || !el('trial-reason').value.trim();
  el('trial-refresh').disabled = busy || !active || !trial;
 };
 async function get(path) {
  const response = await fetch('/api/referral/v1' + path, {credentials:'same-origin', cache:'no-store'});
  const data = await response.json(); if (!response.ok) throw Error(data.error || '读取失败，请重新核对授权');
  return data;
 }
 function option(select,value,text) { const n = document.createElement('option'); n.value = value; n.textContent = text; select.append(n); }
 async function organizations(append = false) {
  if (!append) { org.replaceChildren(); nextOrg = ''; }
  if (!agency.value) return;
  const data = await get('/agencies/' + encodeURIComponent(agency.value) + '/organizations?limit=25' + (append && nextOrg ? '&after=' + encodeURIComponent(nextOrg) : ''));
  if (!active) return;
  for (const item of data.items) if (!item.deleted) option(org,item.organization_id,item.name);
  nextOrg = data.next || '';
 }
 async function act(fn) {
  if (busy || !active) return;
  busy = true; clear(); controls();
  try { await fn(); } catch(e) { if(active) state.textContent = e.message; }
  finally { busy = false; controls(); }
 }
 source.addEventListener('change',() => { if (!busy) clear(); });
 agency.addEventListener('change',() => act(async () => { filterSources(); await organizations(); state.textContent = '请选择客户后核对。'; }));
 org.addEventListener('change',() => { if (!busy) clear(); });
 el('consumption-org-more').addEventListener('click',() => act(() => organizations(true)));
 el('consumption-agency-more').addEventListener('click',() => act(async () => {
  const data = await get('/agencies?limit=25&after=' + encodeURIComponent(nextAgency)); if(!active) return;
  for(const item of data.items) option(agency,item.id,item.name);
  nextAgency = data.next || '';
 }));
 const money = (value, scale = 1000000n, digits = 6) => {
  if(value === null) return '待核对';
  if(typeof value !== 'string' || !/^-?(0|[1-9][0-9]*)$/.test(value)) throw Error('金额格式待核对');
  const n = BigInt(value), abs = n < 0n ? -n : n;
  return (n < 0n ? '-¥' : '¥') + (abs / scale).toString() + '.' + (abs % scale).toString().padStart(digits,'0');
 };
 el('consumption-form').addEventListener('submit',event => {
  event.preventDefault();
  if(!source.value || !agency.value || !org.value) return;
  act(async () => {
   const path = '/import-sources/' + encodeURIComponent(source.value) + '/agencies/' + encodeURIComponent(agency.value) + '/organizations/' + encodeURIComponent(org.value) + '/consumption';
   const data = await get(path); if(!active) return;
   const reasons = {history_unavailable:'尚无完整历史',membership_unavailable:'成员历史待核对',membership_requires_slices:'成员归属不足整月，需核对期间切片',responsibility_requires_slices:'代理责任不足整月，需核对期间切片',directory_changed:'目录已变化，需重新核证',directory_retired:'目录已停用',source_in_progress:'来源为当前试算，数据可能调整'};
   el('consumption-period').textContent = data.month + (data.basis === 'fixed-close' ? ' · 对账定稿' : ' · 当前试算');
   el('consumption-coverage').textContent = reasons[data.reason] || (data.status === 'ready' ? '整月归属已核对；不代表分成已确认' : '待核对');
   el('consumption-usage').textContent = money(data.usage_micro);
   el('consumption-subscription').textContent = money(data.subscription_micro);
   el('consumption-result').hidden = false; reviewed = true; state.textContent = '仅供公司内部核对，尚未发布。';
  });
 });
 async function trialRequest(path, body, key) {
  const csrf = document.cookie.split('; ').find(c => c.startsWith('__Host-monitor_referral_csrf='))?.split('=')[1] || '';
  const response = await fetch('/api/referral/v1' + path,{method:body ? 'POST' : 'GET', credentials:'same-origin',cache:'no-store',headers:body ? {'Content-Type':'application/json','Idempotency-Key':key,'X-Referral-CSRF':csrf} : {},body:body ? JSON.stringify(body) : undefined});
  const data = await response.json(); if(!response.ok) throw Object.assign(Error(data.error || '试算未完成，请核对授权及任务状态'),{status:response.status}); return data;
 }
 async function readTrial() {
  clearTrialNumbers();
  const data = await trialRequest('/import-sources/' + encodeURIComponent(trial.source) + '/agencies/' + encodeURIComponent(trial.agency) + '/organizations/' + encodeURIComponent(trial.org) + '/calculations/' + encodeURIComponent(trial.id));
  if(!active) return;
  if(data.internal_only !== true || data.not_payable !== true) throw Error('试算输出范围待核对');
  const jobs = {ready:'等待处理',running:'正在试算',retry_wait:'等待有界重试',reconcile:'结果待核查，请联系管理员',cancelled:'已取消'};
  el('trial-state').textContent = jobs[data.state] || '状态待核对';
  if(data.state !== 'accepted') return;
  const reasons = {terms_unconfigured:'尚未配置完整条款',terms_require_slices:'月中条款变化，需要期间切片',cost_unknown:'成本证据不完整',cost_basis_unavailable:'缺少承担前成本分解',method_requires_policy:'旧实付方法不适用于当前消费收入，需另定政策',dependencies_changed:'归属、条款或目录已变化，旧金额已隐藏',not_settlement_authorized:'仅供内部参考，不是应付或结算单'};
  el('trial-state').textContent = reasons[data.reason] || '依据待核对';
  if(data.status === 'stale') { hideConsumption(); reviewed = false; state.textContent = '归属、条款或目录已变化，请重新核对消费后试算。'; return; }
  if(!['pending','reference_only'].includes(data.status) || data.currency !== 'CNY') throw Error('试算金额状态待核对');
  el('trial-status').textContent = data.status === 'pending' ? '待核对；未确认金额不作零处理' : '内部参考版本；尚未发布';
  el('trial-rule').textContent = data.rate_bps === null ? '未配置' : (data.method === 'profit' ? '正毛利' : data.method==='revenue'?'客户净消费收入':'旧实付') + ' · ' + (BigInt(data.rate_bps) / 100n).toString() + '.' + (BigInt(data.rate_bps) % 100n).toString().padStart(2,'0') + '%';
  el('trial-quality').textContent = data.cost_quality === 'estimate_included' ? '包含估算，非严格成本确认' : '成本证据未获严格确认';
  for(const name of ['cost','profit','retained']) el('trial-' + name).textContent = money(data[name + '_micro']);
  el('trial-commission').textContent = money(data.commission_fen,100n,2);
  el('trial-reference').textContent = /^[a-f0-9]{32}$/.test(data.trial_id||'') ? '已保存试算编号（复制后到披露审批页单独核验）：'+data.trial_id : '';
  el('trial-result').hidden = false;
 }
 async function trialAction(fn) {
  if(busy || !active) return;
  busy = true; clearTrialNumbers(); controls();
  try { await fn(); } catch(e) { if(active) { clearTrialNumbers(); hideConsumption(); if([401,403,404].includes(e.status)) { reviewed = false; state.textContent = e.message + '；请重新核对授权。'; } el('trial-state').textContent = e.message + '；重试沿用同一请求。'; } }
  finally { busy = false; controls(); }
 }
 for(const [id,event] of [['trial-cost-basis','change'],['trial-reason','input']]) el(id).addEventListener(event,() => { if(!busy) { resetTrial(); controls(); } });
 el('trial-form').addEventListener('submit',event => {
  event.preventDefault();
  if(!reviewed || !sources.find(s => s.source_ref === source.value)?.can_import || !el('trial-cost-basis').value || !el('trial-reason').value.trim()) return;
  trialAction(async () => {
   command ||= {key:crypto.randomUUID(),body:{source_ref:source.value,organization_id:org.value,cost_basis:el('trial-cost-basis').value,reason:el('trial-reason').value},agency:agency.value};
   const out = await trialRequest('/calculations',command.body,command.key); if(!active) return;
   trial = {source:command.body.source_ref,org:command.body.organization_id,agency:command.agency,id:out.job_id};
   await readTrial();
  });
 });
 el('trial-refresh').addEventListener('click',() => { if(trial) trialAction(readTrial); });
 window.addEventListener('pagehide',() => { active = false; clear(); for(const s of [source,agency,org]) s.replaceChildren(); controls(); });
 window.addEventListener('pageshow',event => { if(event.persisted) location.reload(); });
 (async () => {
  try {
   const [sourceList,agencies] = await Promise.all([get('/import-sources'),get('/agencies?limit=25')]);
   if(!active) return;
   sources = sourceList.items;
   for(const a of agencies.items) option(agency,a.id,a.name);
   filterSources();nextAgency = agencies.next || ''; await organizations();
   if(active) state.textContent = sources.length ? '请选择客户后核对。' : '暂无获准来源。';
  } catch(e) { if(active) state.textContent = e.message; }
  finally { busy = false; controls(); }
 })();
})();
