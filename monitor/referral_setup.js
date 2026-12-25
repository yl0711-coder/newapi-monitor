'use strict';
(() => {
  const el = id => document.getElementById(id), status = el('setup-status');
  let active = true, writing = false, refreshing = false, uncertain = false, sequence = 0, mandate = null, detail = null, action = null, next = '';
  const controls = new Set(), groups = new Map();
  const clearButtons = parent => { for (const b of groups.get(parent) || []) controls.delete(b); groups.delete(parent); parent.replaceChildren(); };
  const make = (tag, text) => { const n = document.createElement(tag); n.textContent = text; return n; };
  const csrf = () => document.cookie.split('; ').find(x => x.startsWith('__Host-monitor_referral_csrf='))?.split('=')[1] || '';
  const lock = () => {
    for (const button of controls) button.disabled = writing || refreshing || uncertain || !active;
    for (const id of ['setup-propose', 'setup-approve', 'setup-command']) for (const button of el(id).querySelectorAll('button')) button.disabled = writing || refreshing || uncertain || !active;
    el('setup-more').disabled = writing || refreshing || !active; el('setup-cancel').disabled = writing || refreshing;
  };
  const clearCase = () => { detail = null; action = null; el('setup-detail').hidden = true; el('setup-approve').reset(); el('setup-action').close(); el('setup-command').reset(); el('setup-summary').textContent = ''; clearButtons(el('setup-approvals')); el('setup-target').replaceChildren(); };
  const request = async (path, body) => {
    const key = body ? crypto.randomUUID() : '';
    let r, value;
    try { r = await fetch('/api/referral/v1' + path, { method: body ? 'POST' : 'GET', credentials: 'same-origin', cache: 'no-store', headers: body ? { 'Content-Type': 'application/json', 'X-Referral-CSRF': csrf(), 'Idempotency-Key': key } : {}, body: body ? JSON.stringify(body) : undefined }); value = await r.json(); }
    catch { if (body) uncertain = true; throw new Error(body ? '结果不明，请勿换键重复提交；按操作号核查：' + key : '读取失败，请重试'); }
    if (!r.ok) { if (value.code === 'RECONCILE') uncertain = true; throw new Error((value.error || '操作失败') + (uncertain ? '；操作号：' + key : '')); } return value;
  };
  function button(parent, text, handler, group = parent) { const b = make('button', text); controls.add(b); if (!groups.has(group)) groups.set(group, []); groups.get(group).push(b); b.addEventListener('click', () => { if (!writing && !refreshing && active && !uncertain) return handler(); }); parent.append(b); return b; }
  async function showCase(id) {
    if (writing || !active) return;
    const current = ++sequence, own = mandate; clearCase();
    try {
      const value = await request('/setup-cases/' + id); if (!active || current !== sequence || mandate !== own) return;
      detail = value; el('setup-detail').hidden = false; el('setup-title').textContent = value.case.name;
      el('setup-state').textContent = value.case.state === 'created' ? '已建档，未因此获得管理或财务权限；需另批首次范围，并重新登录。' : '案件状态：' + value.case.state;
      el('setup-summary').textContent = JSON.stringify(value.case, null, 2);
      el('setup-approve').hidden = !(Number(value.actions) & 16) || !['proposed', 'created'].includes(value.case.state);
      el('setup-approve').elements.kind.value = value.case.state === 'created' ? 'scope' : 'agency';
      el('setup-approve').elements.kind.disabled = true;
      el('setup-target').append(make('option', '请选择指定员工'));
      for (const member of value.members) { const option = make('option', member.person_id + ' · 用户 ' + member.user_id); option.value = member.id; el('setup-target').append(option); }
      for (const app of value.approvals) {
        const row = make('article', ''); row.append(make('p', app.id + ' · ' + app.kind + ' · ' + app.state + ' · 批准人 ' + app.approver_person));
        if (app.state === 'approved') {
          for (const op of ['execute', 'revoke']) if ((Number(value.actions) & (op === 'execute' ? 64 : 16)) !== 0) button(row, op === 'execute' ? '核对并执行' : '撤销本人批准单', () => { action = { operation: op, id: app.id, caseID: id }; el('setup-command').reset(); el('setup-action-title').textContent = (op === 'execute' ? '执行' : '撤销') + ' · ' + value.case.name + ' · ' + app.kind; el('setup-action').showModal(); }, el('setup-approvals'));
        }
        el('setup-approvals').append(row);
      }
      status.textContent = '核对案件和批准单；界面提示不代替服务端权限检查。'; lock();
    } catch (e) { if (active && current === sequence) status.textContent = e.message; }
  }
  async function showMandate(own) {
    if (writing || !active) return;
    const current = ++sequence; mandate = own; clearCase(); el('setup-propose').reset(); el('setup-propose').hidden = true; el('setup-revoke-mandate').hidden = true; clearButtons(el('setup-cases'));
    try {
      const value = await request('/setup-mandates/' + own.id + '/cases'); if (!active || current !== sequence || mandate !== own) return;
      for (const item of value.items) button(el('setup-cases'), item.name + ' · ' + item.state, () => showCase(item.id));
      el('setup-propose').hidden = !(Number(own.actions) & 2); el('setup-revoke-mandate').hidden = !(Number(own.actions) & 16);
      status.textContent = '本页可见 ' + value.items.length + ' 个案件；委任上限 ' + own.max_cases + '，提交时校验总额度；有效至 ' + new Date(Number(own.valid_until) * 1000).toLocaleString('zh-CN') + '。限额不授目录或账务权限。'; lock();
    } catch (e) { if (active && current === sequence) status.textContent = e.message; }
  }
  async function list(after = '') {
    if (writing || !active) return;
    const current = ++sequence; mandate = null; clearCase(); el('setup-propose').reset(); el('setup-propose').hidden = true; el('setup-revoke-mandate').hidden = true; clearButtons(el('setup-cases'));
    try {
      const value = await request('/setup-mandates?limit=25' + (after ? '&after=' + after : '')); if (!active || current !== sequence) return;
      clearButtons(el('setup-mandates')); next = value.next; el('setup-more').hidden = !next;
      for (const item of value.items) button(el('setup-mandates'), item.site_id + '/' + item.source_epoch + ' · ' + item.id, () => showMandate(item));
      status.textContent = value.items.length ? '请选择有效委任；之后逐案申请、批准和执行。' : '没有当前有效的具名建档委任，请由负责人另行核准；不会从空目录推导权力。'; lock();
    } catch (e) { if (active && current === sequence) status.textContent = e.message; }
  }
  async function write(path, body, onSuccess) {
    if (writing || refreshing || uncertain || !active) return;
    writing = true; sequence++; lock();
    let result;
    try { result = await request(path, body); if (!active) return; el('setup-command').reset(); el('setup-action').close(); action = null; }
    catch (e) { if (active) status.textContent = e.message; return; }
    finally { writing = false; refreshing = !!result && active; lock(); }
    if (active && result) { try { await onSuccess(result); } catch { if (active) status.textContent = '操作已提交；刷新失败，不要重新执行，请按原案件或批准单核查。'; } finally { refreshing = false; lock(); } }
  }
  el('setup-propose').addEventListener('submit', event => { event.preventDefault(); if (!mandate || el('setup-propose').hidden) return; const own = mandate, body = Object.fromEntries(new FormData(event.target)); body.expected_revision = '0'; return write('/setup-mandates/' + own.id + '/cases', body, async out => { el('setup-propose').reset(); await showMandate(own); await showCase(out.resource_id); status.textContent = '申请已登记，尚未建档；由另一自然人批准后再执行。'; }); });
  el('setup-approve').addEventListener('submit', event => {
    event.preventDefault(); if (!detail || el('setup-approve').hidden) return;
    const own = detail, f = event.target, kind = own.case.state === 'created' ? 'scope' : 'agency';
    const member = own.members.find(m => m.id === f.elements.target_id.value); if (kind === 'scope' && !member) { status.textContent = '请选择本委任的具名受益人'; return; }
    const body = { kind, target_id: kind === 'scope' ? member.id : '', expected_case_revision: own.case.revision, expected_grant: kind === 'scope' ? member.grant_revision : '0', expected_credential: kind === 'scope' ? member.credential_revision : '0', evidence_ref: f.elements.evidence_ref.value, reason: f.elements.reason.value };
    return write('/setup-cases/' + own.case.id + '/approve', body, async out => { await showCase(own.case.id); status.textContent = '批准单 ' + out.resource_id + '；尚未执行。请由另一名有权人员核对执行，不能自授。'; });
  });
  el('setup-command').addEventListener('submit', event => { event.preventDefault(); if (!action) return; const own = action; return write('/setup-approvals/' + own.id + '/' + own.operation, { reason: event.target.elements.reason.value }, async () => { await showCase(own.caseID); status.textContent = '操作已确认；建档不自动得权，首次范围生效后目标员工需重新登录。'; }); });
  el('setup-revoke-mandate').addEventListener('click', () => { if (!mandate || writing || uncertain) return; const own = mandate; const reason = window.prompt('撤销后不能继续建档或首次授权；已授范围须另行撤销。请填写原因：'); if (!reason?.trim()) return; return write('/setup-mandates/' + own.id + '/revoke', { reason }, async () => { await list(); status.textContent = '委任已撤销，未撤销已成立的正常员工授权。'; }); });
  el('setup-cancel').addEventListener('click', () => { if (!writing && !refreshing) { action = null; el('setup-action').close(); } }); el('setup-action').addEventListener('cancel', event => { if (writing || refreshing) event.preventDefault(); else action = null; });
  el('setup-more').addEventListener('click', () => { if (!refreshing) return list(next); });
  window.addEventListener('pagehide', () => { active = false; sequence++; mandate = null; clearCase(); el('setup-propose').reset(); el('setup-propose').hidden = true; clearButtons(el('setup-cases')); clearButtons(el('setup-mandates')); lock(); });
  window.addEventListener('pageshow', event => { if (event.persisted) window.location.reload(); });
  list();
})();
