'use strict';
(() => {
  const el = id => document.getElementById(id), status = el('org-status'), rows = [], agencyButtons = [], orgButtons = [], historyButtons = [];
  let active = true, writing = false, uncertain = false, agency = null, org = null, orgDetails = null, snapshot = null, access = null, view = null, detail = null, target = null, epoch = 0, agencyCursor = '', orgCursor = '', historyCursor = '';
  const knownAgencies = new Map(), knownOrgs = new Map();
  const requestedGroup=new URLSearchParams(window.location?.search||'').get('group_id')||'';
  const requestedAgency=new URLSearchParams(window.location?.search||'').get('agency_id')||'';
  const groupPrefill=/^[1-9][0-9]*$/.test(requestedGroup)&&BigInt(requestedGroup)<=9223372036854775807n?requestedGroup:'';
  const node = (tag, text = '') => { const n = document.createElement(tag); n.textContent = text; return n; };
  const allowed = bit => active && (access?.business_enabled===true||access?.synthetic===true) && (BigInt(access.actions) & BigInt(bit)) !== 0n;
  const controls = () => {
    const lock = !active || writing || uncertain;
    el('org-observe').hidden = !agency || !allowed(2); el('org-propose').hidden = !target || !view || !allowed(2);
    for (const b of [...agencyButtons, ...orgButtons, ...historyButtons, el('org-agency-more'), el('org-more'), el('org-history-more'), el('org-load'), el('org-kind'), el('org-user'), ...el('org-observe').querySelectorAll('button,input'), ...el('org-propose').querySelectorAll('button,input,select'), ...el('org-decision').querySelectorAll('button,input')]) b.disabled = lock;
    el('org-save-observation').disabled = lock || !snapshot;
    const sameBase = detail && view && detail.base_revision === view.head_revision;
    el('org-approve').hidden = !detail || !allowed(16) || !!detail.approval || !sameBase || detail.person_id === access?.person_id;
    el('org-activate').hidden = !detail || !allowed(2) || detail.approval?.state !== 'approved' || !sameBase;
    el('org-revoke').hidden = !detail || !allowed(16) || detail.approval?.state !== 'approved';
    el('org-decision').hidden = el('org-approve').hidden && el('org-activate').hidden && el('org-revoke').hidden;
  };
  const request = async (path, body) => {
    const key = body ? crypto.randomUUID() : '', csrf = document.cookie.split('; ').find(v => v.startsWith('__Host-monitor_referral_csrf='))?.split('=')[1] || '';
    let response, value; try { response = await fetch('/api/referral/v1' + path, { method: body ? 'POST' : 'GET', credentials: 'same-origin', cache: 'no-store', headers: body ? { 'Content-Type': 'application/json', 'X-Referral-CSRF': csrf, 'Idempotency-Key': key } : {}, body: body ? JSON.stringify(body) : undefined }); value = await response.json(); }
    catch { if (body) uncertain = true; throw new Error(body ? '操作结果不明，请勿重试；请核查操作号：' + key : '读取失败，请重试'); }
    if (!response.ok) { if (body && value.code === 'RECONCILE') uncertain = true; throw new Error((value.error || '操作失败') + (uncertain ? '；操作号：' + key : '')); } return value;
  };
  const clearDraft = () => { rows.length = 0; el('org-periods').replaceChildren(); el('org-propose').reset(); };
  const clearDetail = () => { detail = null; el('org-detail').hidden = true; el('org-detail-summary').textContent = ''; el('org-decision').reset(); };
  const clearTimeline = () => { target = null; view = null; historyCursor = ''; historyButtons.length = 0; el('org-history').replaceChildren(); el('org-history-more').hidden = true; clearDraft(); clearDetail(); el('org-head').textContent = ''; };
  function row(value = {}) {
    if (!allowed(2) || writing || uncertain || !target || rows.length >= 100) return;
    const box = node('fieldset'), inputs = {}, kind = target.kind;
    const fields = [['from', '起日（含）', 'date'], ['until', '止日（不含，可空）', 'date']];
    if (kind === 'assignment') fields.push(['agency_id', '责任代理（可选明确直销）', 'agency'], ['agreement_ref', '协议编号', 'text'], ['renumber_ref', '换号权益约定编号', 'text'], ['renewal_ref', '续费权益约定编号', 'text']);
    else if (kind === 'membership') fields.push(['organization_id', '归属组织', 'organization']);
    else fields.push(['method', '分成方式', 'method'], ['percent', '比例（%）', 'text'], ['policy_ref', '合成政策版本', 'text'], ['agreement_ref', '特约协议编号', 'text']);
    for (const [name, label, type] of fields) { const select = ['agency', 'organization', 'method'].includes(type), input = node(select ? 'select' : 'input'), wrapper = node('label', label); if (!select) input.type = type; input.required = name !== 'until' && name !== 'agency_id'; input.autocomplete = 'off'; input.maxLength = 160;
      if (select) { const options = type === 'agency' ? [['', '明确直销'], ...[...knownAgencies].map(([id, a]) => [id, a.name])] : type === 'organization' ? [['', '请选择组织'], ...[...knownOrgs].map(([id, o]) => [id, o.name || '已解散组织'])] : [['', '请选择方式'], ['revenue', '客户净消费收入分成'], ['profit', '正毛利分成'], ['paid', '旧实付口径（需独立政策）']]; for (const [v, text] of options) { const option = node('option', text); option.value = v; input.append(option); } }
      if ((type === 'agency' || type === 'organization') && value[name] && ![...input.children].some(o => o.value === value[name])) { const previous = node('option', '历史标识 · ' + value[name]); previous.value = value[name]; input.append(previous); }
      input.value = name === 'percent' ? value.rate_bps === undefined ? '' : String(Number(value.rate_bps) / 100) : value[name] || ''; inputs[name] = input; wrapper.append(input); box.append(wrapper);
    }
    const record = { box, inputs }, remove = node('button', '移除此区间'); remove.type = 'button'; remove.addEventListener('click', () => { if (!active || writing || uncertain) return; const index = rows.indexOf(record); if (index < 0) return; rows.splice(index, 1); box.remove(); }); box.append(remove); rows.push(record); el('org-periods').append(box); controls();
  }
  const periods = () => rows.map(({ inputs }) => { const v = Object.fromEntries(Object.entries(inputs).map(([k, n]) => [k, n.value])); if (target.kind === 'override') { const percent = v.percent; if (!/^(?:0|[1-9]\d?|100)(?:\.\d{1,2})?$/.test(percent)) throw Error('比例为0–100，最多两位小数；不填不等于0'); const [whole, fraction = ''] = percent.split('.'), bps = BigInt(whole) * 100n + BigInt((fraction + '00').slice(0, 2)); if (bps > 10000n) throw Error('比例不得超过100%'); delete v.percent; v.rate_bps = String(bps); } return v; });
  const versionRefs = intervals => { const refs = {}; if (target.organization_id) { const v = knownOrgs.get(target.organization_id); if (!v) throw Error('请重新读取组织当前观察'); refs[target.organization_id] = v.id; } for (const i of intervals) if (i.organization_id) { const v = knownOrgs.get(i.organization_id); if (!v) throw Error('请先加载关联组织的当前观察'); refs[i.organization_id] = v.id; } if (!intervals.length && target.kind === 'membership') for (const [id, old] of Object.entries(detail?.directory_versions || {})) refs[id] = knownOrgs.get(id)?.id || old; return refs; };
  async function loadTimeline(before = '', internal = false) {
    if (!active || !agency || !org || (writing && !internal) || uncertain) return; const own = org, n = ++epoch; clearDraft(); clearDetail(); view = null; target = null; el('org-history').replaceChildren(); historyButtons.length = 0; controls();
    const kind = el('org-kind').value, uid = kind === 'membership' ? el('org-user').value : '0'; if (kind === 'membership' && !/^[1-9]\d*$/.test(uid)) { status.textContent = '请明确填写账号ID，再读取该账号的组织历史。'; return; }
    const t = { kind, organization_id: kind === 'membership' ? '' : own.organization_id, agency_id: kind === 'override' ? agency.id : '', user_id: uid };
    try { const v = await request('/timelines?' + new URLSearchParams({ ...t, ...(before ? { before } : {}) })); if (!active || org !== own || n !== epoch) return; target = t; view = v; el('org-head').textContent = v.head_id ? '当前内部生效版本：' + v.head_revision : '尚未配置此类业务；不是0，也不是自动直销。';
      for (const item of v.items) { const b = node('button', '版本 ' + item.revision + (item.id === v.head_id ? ' · 当前生效' : ' · 查看')); b.addEventListener('click', () => showRevision(item.id)); historyButtons.push(b); el('org-history').append(b); }
      historyCursor = v.next; el('org-history-more').hidden = v.next === '0'; el('org-copy').hidden = !v.head_id; controls(); return true;
    } catch (e) { if (active && org === own && n === epoch) status.textContent = e.message; return false; }
  }
  async function showRevision(id) {
    if (!active || writing || uncertain || !target) return; const own = org, t = target, n = ++epoch; clearDetail(); controls(); try { const v = await request('/term-revisions/' + id); if (!active || org !== own || target !== t || n !== epoch) return; if (v.kind !== t.kind || v.organization_id !== t.organization_id || v.agency_id !== t.agency_id || v.user_id !== t.user_id) throw Error('版本归属不一致'); detail = v; el('org-detail').hidden = false; el('org-detail-title').textContent = '版本 ' + v.revision; el('org-detail-summary').textContent = JSON.stringify(v, null, 2); controls(); } catch (e) { if (active && org === own && n === epoch) status.textContent = e.message; }
  }
  async function chooseOrg(item) {
    if (!active || writing || uncertain) return; const own = agency, n = ++epoch; org = item; orgDetails = null; clearTimeline(); el('org-business').hidden = false; el('org-business-title').textContent = item.name || '已解散组织'; el('org-observe').elements.group_id.value = item.source_group_id; snapshot = null; el('org-preview-summary').textContent = ''; controls();
    try { const v = await request('/organization-versions/' + item.id); if (!active || agency !== own || org !== item || n !== epoch) return; orgDetails = v; el('org-observation').textContent = '观察版本 ' + v.revision + '；当前记录账号ID：' + v.members.join('、') + '。这不是历史归属证明。'; await loadTimeline(); } catch (e) { if (active && org === item) status.textContent = e.message; }
  }
  async function organizations(after = '') {
    const own = agency, n = ++epoch; org = null; orgDetails = null; snapshot = null; clearTimeline(); el('org-business').hidden = true; el('org-observe').reset(); if(groupPrefill)el('org-observe').elements.group_id.value=groupPrefill; el('org-preview-summary').textContent = ''; controls();
    try { const v = await request('/agencies/' + own.id + '/organizations?limit=25' + (after ? '&after=' + after : '')); if (!active || agency !== own || n !== epoch) return; el('org-list').replaceChildren(); orgButtons.length = 0; for (const item of v.items) { knownOrgs.set(item.organization_id, item); const b = node('button', (item.name || '已解散组织') + ' · 观察v' + item.revision); b.addEventListener('click', () => chooseOrg(item)); orgButtons.push(b); el('org-list').append(b); } orgCursor = v.next; el('org-more').hidden = !orgCursor; if (!v.items.length) el('org-list').append(node('p', '此范围尚无登记的目录观察。')); controls(); } catch (e) { if (active && agency === own && n === epoch) status.textContent = e.message; }
  }
  async function agencies(after = '') {
    if (!active || writing || uncertain) return; const n = ++epoch; agency = null; access = null; org = null; knownOrgs.clear(); clearTimeline(); snapshot = null; el('org-panel').hidden = true; el('org-business').hidden = true; controls();
    try {
      const v = await request('/agencies?limit=25' + (after ? '&after=' + after : '')); if (!active || n !== epoch) return;
      el('org-agencies').replaceChildren(); agencyButtons.length = 0;
      let preselect = null;
      for (const item of v.items) {
        knownAgencies.set(item.id, item); const b = node('button', item.name); agencyButtons.push(b);
        const choose = async () => {
          if (!active || writing || uncertain) return; const n = ++epoch; agency = item; access = null; knownOrgs.clear(); org = null; clearTimeline(); snapshot = null;
          el('org-panel').hidden = false; el('org-business').hidden = true; el('org-title').textContent = item.name; controls();
          try { const rights = await request('/agencies/' + item.id + '/default-terms'); if (!active || agency !== item || n !== epoch) return; access = rights; await organizations(); if (active && agency === item) { const match = groupPrefill && [...knownOrgs.values()].find(o => o.source_group_id === groupPrefill); if (match && requestedAgency === item.id) await chooseOrg(match); status.textContent = '目录观察和业务归属分别管理；只有业务版本需要独立审批并生效。'; } }
          catch (e) { if (active && agency === item) status.textContent = e.message; }
        }; b.addEventListener('click', choose); if (/^[a-f0-9]{32}$/.test(requestedAgency) && item.id === requestedAgency) preselect = choose; el('org-agencies').append(b);
      }
      agencyCursor = v.next; el('org-agency-more').hidden = !agencyCursor; status.textContent = v.items.length ? '请选择代理。' : '当前没有已授权代理。'; controls();
      if (preselect) await preselect();
    } catch (e) { if (active && n === epoch) status.textContent = e.message; }
  }
  el('org-preview').addEventListener('click', async () => { if (!allowed(2) || writing || uncertain || !agency) return; const own = agency, group = el('org-observe').elements.group_id.value, n = ++epoch; snapshot = null; controls(); if (!/^[1-9]\d*$/.test(group)) { status.textContent = '请填写有效的Monitor组织ID'; return; } try { const s = await request('/agencies/' + own.id + '/organization-source/' + group); if (!active || agency !== own || n !== epoch || el('org-observe').elements.group_id.value !== group) return; snapshot = s; el('org-preview-summary').textContent = JSON.stringify(s, null, 2); status.textContent = '仅预览，尚未登记或形成历史归属。'; controls(); } catch (e) { if (active && agency === own && n === epoch) status.textContent = e.message; } });
  el('org-observe').elements.group_id.addEventListener('input', () => { epoch++; snapshot = null; el('org-preview-summary').textContent = ''; controls(); });
  el('org-observe').addEventListener('submit', async event => { event.preventDefault(); if (!allowed(2) || writing || uncertain || !snapshot || !agency) return; const own = agency, s = snapshot, form = event.target; if (form.elements.group_id.value !== s.source_group_id) return; let rev = '0'; for (const v of knownOrgs.values()) if (v.source_group_id === s.source_group_id && v.directory_epoch === s.directory_epoch) rev = v.revision; writing = true; controls(); try { await request('/agencies/' + own.id + '/organization-source/' + s.source_group_id, { expected_revision: rev, expected_digest: s.digest, evidence_ref: form.elements.evidence_ref.value, reason: form.elements.reason.value }); if (!active || agency !== own) return; snapshot = null; await organizations(); status.textContent = '当前目录观察已登记；没有自动创建历史成员、代理责任或分成。'; } catch (e) { if (active && agency === own) status.textContent = e.message; } finally { writing = false; controls(); } });
  el('org-propose').addEventListener('submit', async event => {
    event.preventDefault(); if (!allowed(2) || !view || !target || writing || uncertain) return;
    let intervals, refs; try { intervals = periods(); refs = versionRefs(intervals); } catch (e) { status.textContent = e.message; return; }
    const t = target, own = org, body = { ...t, expected_revision: view.head_revision, intervals: JSON.stringify(intervals), directory_versions: JSON.stringify(refs), evidence_ref: event.target.elements.evidence_ref.value, reason: event.target.elements.reason.value };
    writing = true; controls();
    try { await request('/timelines', body); if (!active || org !== own || target !== t) return; clearDraft(); const refreshed = await loadTimeline('', true); if (active && org === own) status.textContent = '业务版本已保存，尚未审批或生效。' + (refreshed ? '' : '列表刷新失败，请重新读取，不要重复提交。'); }
    catch (e) { if (active && org === own) status.textContent = e.message; } finally { writing = false; controls(); }
  });
  for (const operation of ['approve', 'activate', 'revoke']) el('org-' + operation).addEventListener('click', async () => { if (!detail || writing || uncertain || el('org-' + operation).hidden) return; const own = org, id = detail.id, form = el('org-decision'), body = { reason: form.elements.reason.value }; if (!body.reason || (operation === 'approve' && !form.elements.evidence_ref.value)) { status.textContent = '请填写操作原因及必要的批准依据'; return; } if (operation === 'approve') body.evidence_ref = form.elements.evidence_ref.value; writing = true; controls(); try { await request('/term-revisions/' + id + '/' + operation, body); if (!active || org !== own) return; await loadTimeline('', true); if (active && org === own) status.textContent = operation === 'activate' ? '内部业务规则已生效，未外发、未生成应付。' : operation === 'approve' ? '已批准，尚未生效。' : '未使用批准已撤销。'; } catch (e) { if (active && org === own) status.textContent = e.message; } finally { writing = false; controls(); } });
  el('org-copy').addEventListener('click', async () => { if (!allowed(2) || !view?.head_id || writing || uncertain) return; const own = org, t = target, id = view.head_id, n = ++epoch; writing = true; controls(); try { const r = await request('/term-revisions/' + id); if (!active || org !== own || target !== t || n !== epoch) return; clearDraft(); detail = r; writing = false; for (const i of r.intervals) { const v = t.kind === 'assignment' ? { from: i.from, until: i.until, agency_id: i.agency_id, agreement_ref: i.agreement_ref, renumber_ref: i.renumber_ref, renewal_ref: i.renewal_ref } : t.kind === 'membership' ? { from: i.from, until: i.until, organization_id: i.organization_id } : i; row(v); } status.textContent = '已复制当前完整版本，需填写新的业务依据与原因。'; } catch (e) { if (active && org === own) status.textContent = e.message; } finally { writing = false; controls(); } });
  el('org-add').addEventListener('click', () => row()); el('org-load').addEventListener('click', () => loadTimeline());
  el('org-kind').addEventListener('change', () => { if (writing) return; epoch++; clearTimeline(); el('org-user-label').hidden = el('org-kind').value !== 'membership'; controls(); });
  el('org-user').addEventListener('input', () => { if (writing) return; epoch++; clearTimeline(); controls(); });
  el('org-agency-more').addEventListener('click', () => agencies(agencyCursor)); el('org-more').addEventListener('click', () => { if (active && !writing && !uncertain && agency) return organizations(orgCursor); }); el('org-history-more').addEventListener('click', () => loadTimeline(historyCursor === '0' ? '' : historyCursor));
  window.addEventListener('pagehide', () => { active = false; epoch++; snapshot = null; orgDetails = null; agency = null; org = null; access = null; clearTimeline(); knownOrgs.clear(); el('org-preview-summary').textContent = ''; el('org-list').replaceChildren(); el('org-agencies').replaceChildren(); el('org-panel').hidden = true; el('org-business').hidden = true; controls(); });
  window.addEventListener('pageshow', event => { if (event.persisted) window.location.reload(); }); controls(); agencies();
})();
