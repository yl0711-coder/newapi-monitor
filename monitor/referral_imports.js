'use strict';
(() => {
  const el = id => document.getElementById(id);
  const state = el('import-state'), select = el('import-source'), submit = el('import-submit');
  let sources = [], busy = false, active = true, job = null, command = null;
  const controls = () => {
    select.disabled = busy || !active || sources.length === 0;
    submit.hidden = !sources.find(s => s.source_ref === select.value)?.can_import;
    submit.disabled = busy || !active;
    el('import-refresh').disabled = busy || !active || !job;
  };
  async function request(path, body, key) {
    const csrf = document.cookie.split('; ').find(c => c.startsWith('__Host-monitor_referral_csrf='))?.split('=')[1] || '';
    const response = await fetch('/api/referral/v1' + path, {
      method: body ? 'POST' : 'GET', credentials: 'same-origin', cache: 'no-store',
      headers: body ? {'Content-Type': 'application/json', 'Idempotency-Key': key, 'X-Referral-CSRF': csrf} : {},
      body: body ? JSON.stringify(body) : undefined
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || '操作未完成，请核对授权及任务状态');
    return data;
  }
  async function refresh() {
    if (!job || busy || !active) return;
    busy = true; controls();
    try {
      const data = await request('/import-sources/' + encodeURIComponent(job.source) + '/jobs/' + encodeURIComponent(job.id));
      if (!active) return;
      const names = {ready: '等待处理', running: '正在处理', staged: '已暂存，尚未完成', accepted: '导入完成（尚未发布）', retry_wait: '等待有界重试', reconcile: '结果待核查，请联系管理员', cancelled: '已取消', quarantined: '来源冲突待核查'};
      el('import-job-state').textContent = names[data.state] || '状态待核查';
    } catch (e) {
      if (active) el('import-job-state').textContent = e.message;
    } finally { busy = false; controls(); }
  }
  select.addEventListener('change', () => {
    job = null; command = null; el('import-job').hidden = true; controls();
  });
  el('import-form').addEventListener('submit', async event => {
    event.preventDefault();
    if (busy || !active || !sources.find(s => s.source_ref === select.value)?.can_import) return;
    command ||= {key: crypto.randomUUID(), body: {source_ref: select.value, reason: el('import-reason').value}};
    busy = true; controls();
    try {
      const out = await request('/imports', command.body, command.key);
      if (!active) return;
      job = {source: command.body.source_ref, id: out.job_id};
      el('import-job').hidden = false; state.textContent = '任务已接收，可刷新查看进度。';
    } catch (e) {
      if (active) state.textContent = e.message + '；再次提交将沿用同一请求，不会新建重复导入。';
    } finally { busy = false; controls(); }
  });
  el('import-refresh').addEventListener('click', refresh);
  window.addEventListener('pagehide', () => { active = false; job = null; command = null; sources = []; select.replaceChildren(); el('import-job').hidden = true; el('import-job-state').textContent = ''; el('import-reason').value = ''; controls(); });
  window.addEventListener('pageshow', event => { if (event.persisted) location.reload(); });
  request('/import-sources').then(data => {
    if (!active) return;
    sources = data.items;
    for (const s of sources) {
      const option = document.createElement('option'); option.value = s.source_ref;
      option.textContent = s.month + ' · ' + s.agency_name + ' · ' + s.version + ' · 来源 ' + s.source_ref;
      select.append(option);
    }
    state.textContent = sources.length ? '请选择获准来源。' : '暂无获准来源；不代表没有账单。';
    controls();
  }).catch(e => { if (active) state.textContent = e.message; controls(); });
})();
