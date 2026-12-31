'use strict';
(() => {
  const el = id => document.getElementById(id), status = el('terms-status');
  let active = true, writing = false, uncertain = false, agency = null, view = null, detail = null, seq = 0, directorySeq = 0, agencyNext = '';
  const rows = [], agencyButtons = [], historyButtons = [];
  const node = (tag, text = '') => { const n = document.createElement(tag); n.textContent = text; return n; };
  const allowed = bit => active && (view?.business_enabled===true||view?.synthetic===true) && (BigInt(view.actions) & BigInt(bit)) !== 0n;
  const controls = () => {
    const locked = !active || writing || uncertain;
    el('terms-draft').hidden = !agency || !allowed(2);
    for (const b of [...agencyButtons, ...historyButtons, el('terms-agency-more'), el('terms-more'), el('terms-copy'), el('terms-add'), ...el('terms-draft').querySelectorAll('button,input,select'), ...el('terms-decision').querySelectorAll('button,input')]) b.disabled = locked;
    const sameBase = detail && detail.base_revision === view?.head_revision, approval = detail?.approval;
    el('terms-approve').hidden = !detail || !allowed(16) || !!approval || !sameBase || detail.person_id === view.person_id;
    el('terms-activate').hidden = !detail || !allowed(2) || approval?.state !== 'approved' || !sameBase;
    el('terms-revoke').hidden = !detail || !allowed(16) || approval?.state !== 'approved';
    el('terms-decision').hidden = el('terms-approve').hidden && el('terms-activate').hidden && el('terms-revoke').hidden;
  };
  const request = async (path, body) => {
    const key = body ? crypto.randomUUID() : '', csrf = document.cookie.split('; ').find(v => v.startsWith('__Host-monitor_referral_csrf='))?.split('=')[1] || '';
    let response, value;
    try { response = await fetch('/api/referral/v1' + path, { method: body ? 'POST' : 'GET', credentials: 'same-origin', cache: 'no-store', headers: body ? { 'Content-Type': 'application/json', 'X-Referral-CSRF': csrf, 'Idempotency-Key': key } : {}, body: body ? JSON.stringify(body) : undefined }); value = await response.json(); }
    catch { if (body) uncertain = true; throw new Error(body ? '操作结果不明，请勿重复提交；请核查操作号：' + key : '读取失败，请重试'); }
    if (!response.ok) { if (body && value.code === 'RECONCILE') uncertain = true; throw new Error((value.error || '操作失败') + (uncertain ? '；操作号：' + key : '')); } return value;
  };
  const clearDraft = () => { el('terms-draft').reset(); rows.length = 0; el('terms-periods').replaceChildren(); };
  const clearDetail = () => { detail = null; el('terms-detail').hidden = true; el('terms-summary').textContent = ''; el('terms-decision').reset(); };
  function addPeriod(value = {}) {
    if (!active || writing || uncertain || rows.length >= 100) return;
    const article = node('fieldset'), inputs = {};
    for (const [name, title, type] of [['from', '起日（含）', 'date'], ['until', '止日（不含，可空）', 'date'], ['method', '分成方式', 'select'], ['percent', '比例（%）', 'text'], ['policy_ref', '合成政策版本编号', 'text'], ['agreement_ref', '协议编号', 'text']]) {
      const label = node('label', title), input = node(type === 'select' ? 'select' : 'input'); if (type !== 'select') input.type = type; input.required = name !== 'until'; input.autocomplete = 'off'; input.maxLength = 160;
      if (name === 'method') for (const [v, text] of [['', '请选择'], ['revenue', '客户净消费收入分成'], ['profit', '正毛利分成'], ['paid', '旧实付口径（需独立政策）']]) { const option = node('option', text); option.value = v; input.append(option); }
      input.value = name === 'percent' ? value.rate_bps === undefined ? '' : String(Number(value.rate_bps) / 100) : value[name] || '';
      inputs[name] = input; label.append(input); article.append(label);
    }
    const row = { article, inputs }, remove = node('button', '移除此区间'); remove.type = 'button'; remove.addEventListener('click', () => { if (!active || writing || uncertain) return; const i = rows.indexOf(row); if (i < 0) return; rows.splice(i, 1); article.remove(); }); article.append(remove); rows.push(row); el('terms-periods').append(article); controls();
  }
  const intervals = () => rows.map(({ inputs: p }) => {
    const rate = p.percent.value; if (!/^(?:0|[1-9]\d?|100)(?:\.\d{1,2})?$/.test(rate)) throw new Error('比例请填 0–100，最多两位小数');
    const [whole, fraction = ''] = rate.split('.'), bps = BigInt(whole) * 100n + BigInt((fraction + '00').slice(0, 2)); if (bps > 10000n) throw new Error('比例不得超过 100%');
    return { from: p.from.value, until: p.until.value, method: p.method.value, rate_bps: String(bps), policy_ref: p.policy_ref.value, agreement_ref: p.agreement_ref.value };
  });
  async function showRevision(id) {
    if (!active || writing || uncertain || !agency) return; const own = agency, n = ++seq; clearDetail(); controls();
    try { const v = await request('/term-revisions/' + id); if (!active || agency !== own || n !== seq) return; if (v.agency_id !== own.id) throw new Error('版本归属不一致，请重新读取'); detail = v; el('terms-detail').hidden = false; el('terms-revision-title').textContent = own.name + ' · 版本 ' + v.revision + (view.head_id === v.id ? '（当前生效）' : ''); el('terms-summary').textContent = JSON.stringify(v, null, 2); controls(); }
    catch (e) { if (active && agency === own && n === seq) status.textContent = e.message; }
  }
  async function loadTerms(before = '') {
    const own = agency, n = ++seq; view = null; clearDetail(); controls(); el('terms-history').replaceChildren(); historyButtons.length = 0;
    try { const v = await request('/agencies/' + own.id + '/default-terms' + (before ? '?before=' + before : '')); if (!active || own !== agency || n !== seq) return false;
      view = v; el('terms-head').textContent = v.head_id ? '当前生效版本：' + v.head_revision : '默认分成待配置；不是 0%。';
      for (const r of v.items) { const b = node('button', '版本 ' + r.revision + (r.id === v.head_id ? ' · 当前生效' : ' · 查看')); b.addEventListener('click', () => showRevision(r.id)); historyButtons.push(b); el('terms-history').append(b); }
      if (!v.items.length) el('terms-history').append(node('p', '尚无规则版本。'));
      el('terms-more').hidden = v.next === '0'; el('terms-more').dataset.before = v.next; el('terms-copy').hidden = !v.head_id; controls(); return true;
    } catch (e) { if (active && agency === own && n === seq) throw e; return false; }
  }
  async function agencies(after = '') {
    if (!active || writing || uncertain) return; const n = ++directorySeq; agency = null; view = null; seq++; clearDraft(); clearDetail(); el('terms-panel').hidden = true; controls();
    try { const v = await request('/agencies?limit=25' + (after ? '&after=' + after : '')); if (!active || n !== directorySeq) return;
      agencyButtons.length = 0; el('terms-agencies').replaceChildren(); for (const item of v.items) { const b = node('button', item.name); agencyButtons.push(b); b.addEventListener('click', async () => { if (!active || writing || uncertain) return; directorySeq++; agency = item; view = null; clearDraft(); clearDetail(); el('terms-panel').hidden = false; el('terms-title').textContent = item.name + ' · 默认分成'; controls(); try { if (await loadTerms()) status.textContent = '保存只是提议，不影响当前生效规则。'; } catch (e) { if (active && agency === item) status.textContent = e.message; } }); el('terms-agencies').append(b); }
      agencyNext = v.next; el('terms-agency-more').hidden = !agencyNext; status.textContent = v.items.length ? '请选择代理。' : '当前没有可访问的代理。'; controls();
    } catch (e) { if (active && n === directorySeq) status.textContent = e.message; }
  }
  async function mutate(operation, body, id = '') {
    if (!active || !agency || !view || writing || uncertain) return; const own = agency; writing = true; controls();
    try { const v = await request(operation === 'propose' ? '/agencies/' + own.id + '/default-terms' : '/term-revisions/' + id + '/' + operation, body); if (!active || agency !== own) return; clearDraft(); clearDetail(); const message = operation === 'propose' ? '版本已保存，尚未审批或生效。' : operation === 'approve' ? '已批准，尚未生效。' : operation === 'activate' ? '内部规则已生效；未外发、未生成应付。' : '批准已撤销；历史版本仍保留。';
      try { await loadTerms(); status.textContent = message + ' 版本号：' + v.resource_id; } catch { status.textContent = message + ' 列表刷新失败，请重新读取，不要重复提交。'; }
    } catch (e) { if (active && agency === own) status.textContent = e.message; } finally { writing = false; controls(); }
  }
  el('terms-draft').addEventListener('submit', event => { event.preventDefault(); if (!allowed(2) || writing || uncertain || !view) return; try { return mutate('propose', { expected_revision: view.head_revision, evidence_ref: event.target.elements.evidence_ref.value, reason: event.target.elements.reason.value, intervals: JSON.stringify(intervals()) }); } catch (e) { status.textContent = e.message; } });
  for (const operation of ['approve', 'activate', 'revoke']) el('terms-' + operation).addEventListener('click', () => { if (!detail || writing || uncertain || el('terms-' + operation).hidden) return; const form = el('terms-decision'); if (!form.elements.reason.value || (operation === 'approve' && !form.elements.evidence_ref.value)) { status.textContent = '请填写操作原因，批准时也需要依据编号。'; return; } const body = { reason: form.elements.reason.value }; if (operation === 'approve') body.evidence_ref = form.elements.evidence_ref.value; return mutate(operation, body, detail.id); });
  el('terms-add').addEventListener('click', () => { if (allowed(2)) addPeriod(); });
  el('terms-copy').addEventListener('click', async () => { if (!allowed(2) || writing || uncertain || !view.head_id) return; const own = agency, head = view.head_id, n = ++seq; writing = true; controls(); try { const r = await request('/term-revisions/' + head); if (!active || agency !== own || n !== seq || r.agency_id !== own.id) return; clearDraft(); writing = false; for (const period of r.intervals) addPeriod(period); status.textContent = '已复制当前生效规则；请修改并填写新的版本依据与原因。'; } catch (e) { if (active && agency === own) status.textContent = e.message; } finally { writing = false; controls(); } });
  el('terms-agency-more').addEventListener('click', () => agencies(agencyNext)); el('terms-more').addEventListener('click', () => { if (active && !writing && !uncertain && agency) { clearDraft(); return loadTerms(el('terms-more').dataset.before).catch(e => { if (active) status.textContent = e.message; }); } });
  window.addEventListener('pagehide', () => { active = false; seq++; directorySeq++; clearDraft(); clearDetail(); agency = null; view = null; el('terms-agencies').replaceChildren(); el('terms-history').replaceChildren(); el('terms-panel').hidden = true; controls(); });
  window.addEventListener('pageshow', event => { if (event.persisted) window.location.reload(); }); controls(); agencies();
})();
