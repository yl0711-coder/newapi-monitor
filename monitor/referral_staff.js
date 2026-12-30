'use strict';
(() => {
  const el = id => document.getElementById(id), status = el('staff-status');
  let active = true, busy = false, uncertain = false, sequence = 0, mode = '', target = null, approval = null, next = '';
  const buttons = [];
  const csrf = () => document.cookie.split('; ').find(x => x.startsWith('__Host-monitor_referral_csrf='))?.split('=')[1] || '';
  const controls = () => {
    el('staff-mode').disabled = busy; el('staff-load').disabled = busy;
    el('staff-more').disabled = busy;
    for (const b of buttons) b.disabled = busy || uncertain;
    for (const id of ['staff-approve', 'staff-lookup', 'staff-execute']) for (const b of el(id).querySelectorAll('button')) b.disabled = busy || uncertain;
  };
  const clear = () => {
    target = null; approval = null;
    for (const id of ['staff-editor', 'staff-checker', 'staff-execute']) el(id).hidden = true;
    for (const id of ['staff-approve', 'staff-lookup', 'staff-execute']) el(id).reset();
    el('staff-approval-content').textContent = '';
  };
  async function request(path, body) {
    const key = body ? crypto.randomUUID() : '';
    let response, value;
    try {
      response = await fetch('/api/referral/v1' + path, { method: body ? 'POST' : 'GET', credentials: 'same-origin', cache: 'no-store', headers: body ? { 'Content-Type': 'application/json', 'X-Referral-CSRF': csrf(), 'Idempotency-Key': key } : {}, body: body ? JSON.stringify(body) : undefined });
      value = await response.json();
    } catch { if (body) uncertain = true; throw new Error(body ? '操作结果不明，不得重复提交；请按操作号核查：' + key : '读取失败，请重试'); }
    if (!response.ok) { if (value.code === 'RECONCILE') uncertain = true; throw new Error((value.error || '操作失败') + (uncertain ? '；操作号：' + key : '')); }
    return value;
  }
  async function load(after = '') {
    if (!active || busy) return;
    const current = ++sequence, ownMode = el('staff-mode').value; mode = ''; clear(); el('staff-list').replaceChildren(); buttons.length = 0; el('staff-more').hidden = true;
    try {
      const page = await request('/staff-directory/' + ownMode + '?limit=25' + (after ? '&after=' + after : ''));
      if (!active || sequence !== current) return;
      mode = ownMode; next = page.next; el('staff-more').hidden = !next; el('staff-checker').hidden = false;
      for (const item of page.items) {
        const b = document.createElement('button'); b.textContent = item.site_id + '/' + item.source_epoch + ' · 用户 ' + item.user_id + ' · ' + item.person_id + (item.enabled ? '' : '（已停用）'); buttons.push(b);
        b.addEventListener('click', () => {
          if (busy || uncertain || !active || mode !== 'approve') return;
          sequence++; clear(); target = item; el('staff-checker').hidden = false; el('staff-editor').hidden = false;
          el('staff-target').textContent = b.textContent + ' · 授权版本 ' + item.grant_revision;
          const f = el('staff-approve'); f.elements.agency_ids.value = item.agencies.join(','); f.elements.valid_from.value = item.valid_from; f.elements.valid_until.value = item.valid_until; f.elements.enabled.value = String(item.enabled);
          for (const input of el('staff-capabilities').querySelectorAll('input')) input.checked = (Number(item.capabilities) & Number(input.value)) !== 0;
        }); el('staff-list').append(b);
      }
      status.textContent = page.items.length ? (mode === 'approve' ? '选择员工填写完整新授权；本人不能审批自己的授权。' : '请从批准人取得批准单 ID，读取核对后执行。') : '当前范围没有可管理人员；空范围不代表全部人员。';
    } catch (e) { if (active && sequence === current) status.textContent = e.message; } finally { controls(); }
  }
  async function write(path, body, success) {
    if (!active || busy || uncertain) return;
    busy = true; sequence++; controls();
    try { const out = await request(path, body); if (active) { clear(); success(out); } }
    catch (e) { if (active) status.textContent = e.message; } finally { busy = false; controls(); }
  }
  el('staff-load').addEventListener('click', () => load());
  el('staff-more').addEventListener('click', () => load(next));
  el('staff-mode').addEventListener('change', () => { if (!busy) { sequence++; mode = ''; clear(); el('staff-list').replaceChildren(); el('staff-more').hidden = true; status.textContent = '请重新读取当前职责目录。'; } });
  el('staff-approve').addEventListener('submit', event => {
    event.preventDefault(); if (!target || mode !== 'approve' || busy || uncertain) return;
    const own = target, body = Object.fromEntries(new FormData(event.target));
    for (const key of ['read', 'manage', 'prepare', 'review', 'approve', 'publish', 'grant', 'export', 'cashier']) delete body[key];
    let capabilities = 1; for (const input of el('staff-capabilities').querySelectorAll('input')) if (input.checked) capabilities |= Number(input.value);
    body.capabilities = String(capabilities); body.expected_grant = own.grant_revision; body.expected_credential = own.credential_revision;
    return write('/staff/' + own.id + '/grants', body, out => { el('staff-checker').hidden = false; el('staff-lookup').elements.approval_id.value = out.approval_id; status.textContent = '批准单：' + out.approval_id + '；尚未执行，请由另一名授权人员核对后执行。'; });
  });
  el('staff-lookup').addEventListener('submit', async event => {
    event.preventDefault(); if (!mode || busy || uncertain || !active) return;
    const id = event.target.elements.approval_id.value, current = ++sequence, ownMode = mode; approval = null; el('staff-execute').hidden = true; el('staff-approval-content').textContent = '';
    if (!/^[a-f0-9]{32}$/.test(id)) { status.textContent = '批准单 ID 格式无效'; return; }
    try {
      const out = await request('/staff-grants/' + id + '/' + ownMode);
      if (!active || current !== sequence || mode !== ownMode) return;
      approval = out; el('staff-approval-content').textContent = JSON.stringify(out, null, 2);
      el('staff-execute').hidden = out.state !== 'approved'; el('staff-apply').hidden = ownMode !== 'grant'; el('staff-revoke').hidden = ownMode !== 'approve';
      status.textContent = '核对目标、完整范围、期限和批准依据；执行时服务端再次检查。';
    } catch (e) { if (active && current === sequence) status.textContent = e.message; }
  });
  const command = operation => { if (!approval || approval.state !== 'approved' || (operation === 'apply' ? mode !== 'grant' : mode !== 'approve')) return; const reason = el('staff-execute').elements.reason.value; if (!reason.trim()) { status.textContent = '请填写原因'; return; } return write('/staff-grants/' + approval.id + '/' + operation, { reason }, () => { el('staff-checker').hidden = false; status.textContent = operation === 'apply' ? '已执行；目标人员旧会话已失效，需重新登录。' : '已撤销批准单，不能再执行。'; }); };
  el('staff-execute').addEventListener('submit', event => { event.preventDefault(); return command('apply'); });
  el('staff-revoke').addEventListener('click', () => command('revoke'));
  window.addEventListener('pagehide', () => { active = false; sequence++; clear(); el('staff-list').replaceChildren(); });
  window.addEventListener('pageshow', event => { if (event.persisted) window.location.reload(); });
  controls();
})();
