'use strict';
(() => {
  const el = id => document.getElementById(id), node = (tag, text = '') => { const n = document.createElement(tag); n.textContent = text; return n; };
  let agency = null, generation = 0, financeGeneration = 0, active = true, writing = false, uncertain = false, view = null, head = null;
  const form = el('agency-rule-form'), status = el('agency-overview-status');
  const date = new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Shanghai', year: 'numeric', month: '2-digit', day: '2-digit' }).formatToParts(new Date());
  const dateValue = kind => date.find(p => p.type === kind).value;
  el('agency-month').value = dateValue('year') + '-' + dateValue('month');
  const monthOK = v => /^\d{4}-(?:0[1-9]|1[0-2])$/.test(v);
  const money = (value, scale) => {
    if (typeof value !== 'string' || !/^-?(?:0|[1-9]\d*)$/.test(value)) return '待确认';
    const n = BigInt(value), absolute = n < 0n ? -n : n, cents = (absolute * 100n + scale / 2n) / scale;
    return (n < 0n && cents ? '-¥' : '¥') + (cents / 100n).toLocaleString('en-US') + '.' + String(cents % 100n).padStart(2, '0');
  };
  const percent = value => /^\d+$/.test(value || '') ? String(BigInt(value) / 100n) + '.' + String(BigInt(value) % 100n).padStart(2, '0') + '%' : '未配置';
  const method = v => v === 'profit' ? '毛利分成' : v === 'revenue' ? '收入分成' : v === 'paid' ? '历史实付口径' : '未配置';
  const controls = () => {
    form.hidden = !active || !agency?.enabled || !view?.business_enabled && !view?.synthetic || !(BigInt(view?.actions || '0') & 2n);
    for (const input of form.querySelectorAll('input,select,button')) input.disabled = !active || writing || uncertain || !head;
    el('agency-month').disabled = writing || !active;
    el('agency-refresh').disabled = writing || !active;
  };
  const request = async (path, body) => {
    const key = body ? crypto.randomUUID() : '', csrf = document.cookie.split('; ').find(v => v.startsWith('__Host-monitor_referral_csrf='))?.split('=')[1] || '';
    let response, value;
    try {
      response = await fetch('/api/referral/v1' + path, { method: body ? 'POST' : 'GET', credentials: 'same-origin', cache: 'no-store', headers: body ? { 'Content-Type': 'application/json', 'X-Referral-CSRF': csrf, 'Idempotency-Key': key } : {}, body: body ? JSON.stringify(body) : undefined });
      value = await response.json();
    } catch { if (body) uncertain = true; throw Error(body ? '保存结果待核查，请勿重复提交；操作号：' + key : '读取失败，请刷新重试'); }
    if (!response.ok) { if (body && value.code === 'RECONCILE') uncertain = true; throw Error((value.error || '操作失败') + (uncertain ? '；操作号：' + key : '')); }
    return value;
  };
  const clearFinance = () => { financeGeneration++; el('agency-finance-rows').replaceChildren(); el('agency-finance-summary').replaceChildren(); el('agency-finance-status').textContent = ''; };
  async function finance() {
    clearFinance();
    if (!active || !agency) return;
    const own = agency, month = el('agency-month').value, principal = el('agency-recipient').value, n = financeGeneration;
    if (!monthOK(month) || !principal) { el('agency-finance-status').textContent = '请选择已激活的门户账号查看。'; return; }
    el('agency-finance-status').textContent = '正在读取 Finance 已发布月报…';
    try {
      const result = await request('/agencies/' + own.id + '/portal-preview?' + new URLSearchParams({ month, principal_id: principal }));
      if (!active || agency !== own || n !== financeGeneration) return;
      if (result.agency_id !== own.id || result.month !== month || result.principal_id !== principal) throw Error('月报归属不一致，请重新读取');
      const totals = [0n, 0n, 0n, 0n], complete = [true, true, true, true];
      for (const item of result.items) {
        const row = node('tr'), monthly = item.monthly;
        const values = [monthly?.revenue_micro, monthly?.cost_micro, monthly?.profit_micro, item.estimate_fen];
        for (let i = 0; i < 4; i++) { if (typeof values[i] === 'string' && /^-?(?:0|[1-9]\d*)$/.test(values[i])) totals[i] += BigInt(values[i]); else complete[i] = false; }
        const cols = [item.alias, money(values[0], 1000000n), money(values[1], 1000000n), money(values[2], 1000000n), method(monthly?.method), percent(monthly?.rate_bps), money(values[3], 100n)];
        for (const value of cols) row.append(node('td', value));
        if (monthly?.cost_status === 'estimated') row.children[2].append(node('small', '（估算）'));
        el('agency-finance-rows').append(row);
      }
      if (result.items.length) for (const [i, label] of ['客户收入', '客户成本', '客户毛利', '预计收益'].entries()) { const card = node('article', label); card.append(node('strong', complete[i] ? money(String(totals[i]), i === 3 ? 100n : 1000000n) : '待确认')); el('agency-finance-summary').append(card); }
      el('agency-finance-status').textContent = result.items.length ? month + ' · ' + result.items.length + ' 家客户，与该账号 Finance 当前已发布结果一致。' : '该账号在此月份尚无可用的已发布月报，请先完成试算、审批与发布。';
    } catch (e) { if (active && agency === own && n === financeGeneration) { clearFinance(); el('agency-finance-status').textContent = e.message; } }
  }
  async function refresh() {
    if (!active || writing || !agency) return;
    const own = agency, month = el('agency-month').value, n = ++generation;
    view = null; head = null; form.reset(); clearFinance(); controls();
    el('agency-groups').replaceChildren(); el('agency-rule-current').replaceChildren(); el('agency-recipient').replaceChildren(node('option', '请选择已激活账号')); el('agency-recipient').value = '';
    if (!monthOK(month)) { status.textContent = '请选择有效月份'; return; }
    status.textContent = '正在读取关联客户和分成配置…';
    try {
      const [overview, terms] = await Promise.all([request('/agencies/' + own.id + '/overview?month=' + month), request('/agencies/' + own.id + '/default-terms')]);
      if (!active || agency !== own || generation !== n) return;
      if (overview.agency_id !== own.id || overview.month !== month || terms.agency_id !== own.id) throw Error('配置归属不一致');
      const current = terms.head_id ? await request('/term-revisions/' + terms.head_id) : { intervals: [] };
      if (!active || agency !== own || generation !== n) return;
      if (terms.head_id && (current.id !== terms.head_id || current.agency_id !== own.id || current.kind !== 'default' || current.revision !== terms.head_revision)) throw Error('生效版本不一致，请刷新');
      view = terms; head = current;
      for (const item of overview.organizations) {
        const card = node('article'); card.className = 'agency-group-card'; card.append(node('strong', item.name + (item.deleted ? '（已解散）' : '')), node('p', '责任期间：' + item.from + ' 至 ' + (item.until || '长期')));
        const link = node('a', '关联／特约分成'); link.href = '/referral/organizations?' + new URLSearchParams({ group_id: item.group_id, agency_id: own.id }); card.append(link); el('agency-groups').append(card);
      }
      if (!overview.organizations.length) el('agency-groups').append(node('p', '此月份尚无已生效的关联客户。请从用户用量的客户分组中关联，或在此管理关联。'));
      for (const interval of current.intervals) { const p = node('p', interval.from + ' 至 ' + (interval.until || '长期') + ' · ' + method(interval.method) + ' ' + percent(interval.rate_bps)); p.className = 'agency-rule-period'; el('agency-rule-current').append(p); }
      if (!current.intervals.length) el('agency-rule-current').append(node('p', '尚未配置默认分成。'));
      const eligible = overview.recipients.filter(v => v.enabled && v.activated);
      for (const recipient of eligible) { const option = node('option', recipient.login); option.value = recipient.id; el('agency-recipient').append(option); }
      if (eligible.length === 1) el('agency-recipient').value = eligible[0].id;
      status.textContent = overview.organizations.length + ' 段客户关联；默认规则版本 ' + terms.head_revision + '。客户特约优先于默认规则。';
      controls(); await finance();
    } catch (e) { if (active && agency === own && generation === n) { view = null; head = null; status.textContent = e.message; controls(); } }
  }
  // Overlay only the requested interval; preserve past/future contract history.
  const overlay = (periods, change) => {
    const from = change.from, until = change.until || '9999-12-31', result = [];
    if (!/^\d{4}-\d{2}-\d{2}$/.test(from) || from >= until) throw Error('请填写正确的生效、结束日期');
    for (const old of periods) {
      const end = old.until || '9999-12-31';
      if (end <= from || old.from >= until) result.push({ ...old });
      else { if (old.from < from) result.push({ ...old, until: from }); if (end > until) result.push({ ...old, from: until }); }
    }
    result.push(change); result.sort((a, b) => a.from.localeCompare(b.from));
    if (result.length > 100) throw Error('规则区间过多，请到历史版本页面管理'); return result;
  };
  form.addEventListener('submit', async event => {
    event.preventDefault(); if (!active || writing || uncertain || form.hidden || !head || !agency || !view) return;
    const own = agency, n = generation;
    try {
      const v = Object.fromEntries(new FormData(form)), value = v.percent;
      if (!/^(?:0|[1-9]\d?|100)(?:\.\d{1,2})?$/.test(value)) throw Error('比例为 0–100，最多两位小数');
      const [whole, fraction = ''] = value.split('.'), bps = BigInt(whole) * 100n + BigInt((fraction + '00').slice(0, 2));
      if (bps > 10000n || !['profit', 'revenue'].includes(v.method)) throw Error('分成方式或比例无效');
      const intervals = overlay(head.intervals, { from: v.from, until: v.until, method: v.method, rate_bps: String(bps), policy_ref: v.policy_ref, agreement_ref: v.agreement_ref });
      writing = true; controls();
      const out = await request('/agencies/' + own.id + '/default-terms', { expected_revision: view.head_revision, evidence_ref: v.evidence_ref, reason: v.reason, intervals: JSON.stringify(intervals) });
      if (!active || agency !== own || generation !== n) return;
      form.reset(); status.textContent = '分成配置已保存为待审批版本。请在“审批与历史版本”审批生效，再试算并发布。版本：' + out.resource_id;
    } catch (e) { if (active && agency === own && generation === n) status.textContent = e.message; }
    finally { writing = false; controls(); }
  });
  window.referralOverview = { busy: () => writing, select(value) {
    agency = value; generation++; view = null; head = null; form.reset(); clearFinance(); controls();
    el('agency-groups').replaceChildren(); el('agency-rule-current').replaceChildren(); el('agency-recipient').replaceChildren(); status.textContent = '';
    el('agency-overview').hidden = !value;
    if (!value || !active) return;
    el('agency-overview-title').textContent = value.name + ' · 经营概览';
    el('agency-associate').href = '/referral/organizations?agency_id=' + encodeURIComponent(value.id);
    refresh();
  } };
  el('agency-month').addEventListener('change', refresh); el('agency-refresh').addEventListener('click', refresh); el('agency-recipient').addEventListener('change', finance);
  window.addEventListener('pagehide', () => { active = false; agency = null; generation++; view = null; head = null; form.reset(); clearFinance(); el('agency-groups').replaceChildren(); el('agency-rule-current').replaceChildren(); el('agency-recipient').replaceChildren(); el('agency-overview').hidden = true; controls(); });
  window.addEventListener('pageshow', event => { if (event.persisted) window.location.reload(); });
})();
