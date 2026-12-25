'use strict';
const assert = require('node:assert/strict'), fs = require('node:fs'), vm = require('node:vm');
const script = fs.readFileSync(require('node:path').join(__dirname, '../monitor/referral_overview.js'), 'utf8');
class Element {
  constructor(tag = '') { this.tag = tag; this.children = []; this.events = {}; this.elements = {}; this.value = ''; this.hidden = false; this.disabled = false; this.textContent = ''; }
  append(...items) { this.children.push(...items); }
  replaceChildren(...items) { this.children = items; }
  addEventListener(name, fn) { this.events[name] = fn; }
  querySelectorAll() { return Object.values(this.elements); }
  reset() { for (const input of Object.values(this.elements)) input.value = ''; }
  emit(name) { return this.events[name]?.({ target: this, preventDefault() {} }); }
}
const flush = async () => { for (let i = 0; i < 30; i++) await Promise.resolve(); };
const response = (value, ok = true) => ({ ok, json: async () => value });
const aid = 'b'.repeat(32), bid = 'c'.repeat(32), pid = 'd'.repeat(32), hid = 'e'.repeat(32);
const agencies = [{ id: aid, name: '代理甲', enabled: true }, { id: bid, name: '代理乙', enabled: true }];
const interval = { from: '2026-10-01', until: '', method: 'profit', rate_bps: '2500', policy_ref: 'prior-policy', agreement_ref: 'prior-contract' };
const view = id => ({ agency_id: id, head_id: id === bid ? '9'.repeat(32) : hid, head_revision: '2', actions: '2', business_enabled: true });
const overview = id => ({ agency_id: id, month: '2026-11', organizations: [{ name: '<img onerror=bad()>客户', group_id: '17', from: '2026-11-01', until: '', deleted: false }], recipients: [{ id: pid, login: 'partner', enabled: true, activated: true }] });
const financial = id => ({ agency_id: id, principal_id: pid, month: '2026-11', items: [{ alias: '客户甲', monthly: { revenue_micro: '650000000', cost_micro: '330000000', profit_micro: '320000000', method: 'profit', rate_bps: '2500', cost_status: 'allocated' }, estimate_fen: '8000' }] });
function handler(url) {
  const id = url.includes(bid) || url.includes('9'.repeat(32)) ? bid : aid;
  if (url.includes('/overview?')) return response(overview(id));
  if (url.endsWith('/default-terms')) return response(view(id));
  if (url.includes('/term-revisions/')) return response({ id: view(id).head_id, agency_id: id, kind: 'default', revision: '2', intervals: [{ ...interval }] });
  if (url.includes('/portal-preview?')) return response(financial(id));
  throw Error('unexpected ' + url);
}
function fixture(fetcher = handler) {
  const nodes = new Map(), events = {}, window = { addEventListener: (name, fn) => { events[name] = fn; } };
  const get = id => { if (!nodes.has(id)) nodes.set(id, new Element()); return nodes.get(id); };
  const form = get('agency-rule-form');
  for (const name of ['method', 'percent', 'from', 'until', 'policy_ref', 'agreement_ref', 'evidence_ref', 'reason']) form.elements[name] = new Element('input');
  let serial = 0;
  class FormData { constructor(value) { this.form = value; } *[Symbol.iterator]() { for (const [name, input] of Object.entries(this.form.elements)) yield [name, input.value]; } }
  vm.runInNewContext(script, { document: { getElementById: get, createElement: tag => new Element(tag), cookie: '__Host-monitor_referral_csrf=' + 'f'.repeat(64) }, window, fetch: fetcher, crypto: { randomUUID: () => 'command-' + (++serial) }, Intl, Date, URLSearchParams, FormData, console });
  get('agency-month').value = '2026-11';
  const select = async (item = agencies[0]) => { window.referralOverview.select(item); await flush(); };
  const draft = (change = {}) => { for (const [name, value] of Object.entries({ method: 'revenue', percent: '8.25', from: '2026-11-10', until: '2026-11-20', policy_ref: 'policy-v2', agreement_ref: 'contract-v2', evidence_ref: 'proof-v2', reason: 'reviewed change', ...change })) form.elements[name].value = value; };
  return { get, window, events, select, form, draft };
}
async function main() {
  const app = fixture(); await app.select();
  assert.equal(app.get('agency-overview').hidden, false); assert.equal(app.form.hidden, false);
  const row = app.get('agency-finance-rows').children[0];
  assert.deepEqual(row.children.map(n => n.textContent), ['客户甲', '¥650.00', '¥330.00', '¥320.00', '毛利分成', '25.00%', '¥80.00']);
  const group = app.get('agency-groups').children[0];
  assert.equal(group.children[0].textContent, '<img onerror=bad()>客户'); assert.equal(group.children[0].children.length, 0);
  assert(group.children[2].href.includes('agency_id=' + aid)); assert(group.children[2].href.includes('group_id=17'));
  app.draft(); app.window.referralOverview.select(agencies[1]); assert.equal(app.form.elements.percent.value, ''); assert.equal(app.get('agency-finance-rows').children.length, 0); await flush();

  let completeA;
  const delayed = fixture(async url => url.includes(aid) && url.includes('/overview?') ? new Promise(resolve => { completeA = resolve; }) : handler(url));
  await delayed.select(); await delayed.select(agencies[1]); completeA(response(overview(aid))); await flush();
  assert.equal(delayed.get('agency-overview-title').textContent, '代理乙 · 经营概览'); assert(delayed.get('agency-associate').href.includes(bid));
  assert.match(delayed.get('agency-overview-status').textContent, /规则版本 2/);

  let writes = 0, saved;
  const editing = fixture(async (url, options) => { if (options.method === 'POST') { writes++; saved = JSON.parse(options.body); assert.equal(options.headers['X-Referral-CSRF'], 'f'.repeat(64)); assert(options.headers['Idempotency-Key']); return response({ resource_id: 'f'.repeat(32) }); } return handler(url); });
  await editing.select(); editing.draft(); await editing.form.emit('submit');
  assert.equal(writes, 1); assert.equal(saved.expected_revision, '2');
  const periods = JSON.parse(saved.intervals); assert.equal(periods.length, 3); assert.equal(periods[0].from, interval.from); assert.equal(periods[0].until, '2026-11-10'); assert.equal(periods[0].rate_bps, '2500'); assert.equal(periods[1].method, 'revenue'); assert.equal(periods[1].rate_bps, '825'); assert.equal(periods[2].from, '2026-11-20'); assert.equal(periods[2].until, ''); assert.equal(periods[2].policy_ref, interval.policy_ref); assert.match(editing.get('agency-overview-status').textContent, /待审批/);
  for (const bad of ['100.01', '25.125', '', '-1', '0.001', '1e2']) { editing.draft({ percent: bad }); await editing.form.emit('submit'); } assert.equal(writes, 1);

  let attempts = 0;
  const unknown = fixture(async (url, options) => { if (options.method === 'POST') { attempts++; throw Error('response lost'); } return handler(url); });
  await unknown.select(); unknown.draft(); await unknown.form.emit('submit'); unknown.draft(); await unknown.form.emit('submit'); assert.equal(attempts, 1); assert.equal(unknown.form.elements.percent.disabled, true); assert.match(unknown.get('agency-overview-status').textContent, /待核查/);
  await unknown.select(agencies[1]); unknown.draft(); await unknown.form.emit('submit'); assert.equal(attempts, 1);

  let readOnlyWrites = 0;
  const readonly = fixture(async (url, options) => { if (options.method === 'POST') readOnlyWrites++; if (url.endsWith('/default-terms')) return response({ ...view(aid), actions: '0' }); return handler(url); });
  await readonly.select(); readonly.draft(); await readonly.form.emit('submit'); assert.equal(readonly.form.hidden, true); assert.equal(readOnlyWrites, 0); assert.equal(readonly.get('agency-finance-rows').children.length, 1);

  const pending = fixture(async url => { if (url.includes('/portal-preview?')) { const data = financial(aid); data.items[0].monthly.cost_micro = null; data.items[0].monthly.profit_micro = null; data.items[0].estimate_fen = null; return response(data); } return handler(url); });
  await pending.select(); assert.equal(pending.get('agency-finance-rows').children[0].children[2].textContent, '待确认'); assert.equal(pending.get('agency-finance-summary').children[1].children[0].textContent, '待确认');
  const empty = fixture(async url => url.includes('/portal-preview?') ? response({ ...financial(aid), items: [] }) : handler(url)); await empty.select(); assert.equal(empty.get('agency-finance-summary').children.length, 0); assert.match(empty.get('agency-finance-status').textContent, /尚无/);
  app.events.pagehide(); assert.equal(app.get('agency-overview').hidden, true); assert.equal(app.get('agency-finance-rows').children.length, 0);
  console.log(JSON.stringify({ ok: true, checks: ['published amounts 2dp', 'safe organization deep link/text', 'switch clears draft and data', 'late agency read ignored', 'dated rule preserves history', 'precise percentage/CSRF/base version', 'unknown write no retry', 'read-only cannot save', 'unknown money not zero', 'unpublished not fake zero', 'page exit clears'] }));
}
main().catch(e => { console.error(e); process.exitCode = 1; });
