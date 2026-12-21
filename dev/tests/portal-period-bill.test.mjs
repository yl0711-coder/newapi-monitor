import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

const source = fs.readFileSync(new URL('../../monitor/portal_period_bill.js', import.meta.url), 'utf8');
const flush = () => new Promise(resolve => setImmediate(resolve));

function fixture(replies) {
  const nodes = {}, calls = [], timers = [];
  const make = () => ({style: {}, dataset: {}, value: '', innerHTML: '', textContent: '', disabled: false, children: [], events: {}, classList: {toggle() {}}, setAttribute() {}, append() {}, addEventListener(k, fn) { this.events[k] = fn; }});
  const node = id => nodes[id] ||= make();
  const ctx = vm.createContext({document: {createElement: make}, $: node, location: {}, AbortController, URLSearchParams,
    esc: String, fmtNum: String, monthlyMoney: v => '¥' + v, renderMonthlyStatement: d => 'detail ' + d.publication, expandMonthlyTokens() {}, loadMonthlyList() {},
    setTimeout: fn => timers.push(fn), clearTimeout() {},
    fetch: async (url, options) => { calls.push({url, method: options.method || 'GET', body: options.body}); const data = replies(url, options); if (data instanceof Error) throw data; return {status: 200, ok: true, json: async () => data}; }});
  vm.runInContext(source, ctx);
  const press = async dataset => { nodes.periodContent.events.click({target: {closest: () => ({dataset, disabled: false})}}); await flush(); };
  return {node, calls, timers, press, tick: async () => { timers.pop()(); await flush(); }, open: async () => { ctx.loadMonthlyList(); await flush(); }};
}
const month = (value, state, amount) => ({period: 'month:' + value, label: value, from: value + '-01', to: value + '-30', state, ...(amount ? {publication: 'p', recharge_total: '1', consumption: {amount, requests: 7}} : {})});

test('amounts are shown only for issued bills and months open through the monthly API', async () => {
  const f = fixture(url => url.startsWith('/api/monthly-statement?') ? {data: {publication: 'p'}} : {last: '2026-11-30', next_available: '2027-01-01', items: [month('2026-11', 'not_requested'), month('2026-10', 'available', '42.00')]});
  await f.open();
  const [pending, issued] = f.node('periodContent').innerHTML.split('data-period-row=').slice(1);
  assert.ok(!pending.includes('¥') && pending.includes('data-period-make="month:2026-11"') && !pending.includes('data-period-save'));
  assert.ok(issued.includes('¥42.00') && issued.includes('data-period-save="month:2026-10"') && !issued.includes('data-period-make'));
  assert.equal(f.node('periodDay').value, ''); // long periods never move the day picker
  await f.press({periodView: 'month:2026-10'});
  assert.equal(f.calls.at(-1).url, '/api/monthly-statement?month=2026-10');
  assert.equal(f.node('periodContent').innerHTML, 'detail p');
});

test('several requested bills are followed together and submitted once each', async () => {
  let ready = false;
  const f = fixture((url, options) => {
    if (url.includes('/generate')) return {period: JSON.parse(options.body).period, state: 'queued', message: 'm'};
    if (url.includes('/status')) return {state: ready ? 'available' : 'processing', message: 'm'};
    return {last: '2026-11-30', next_available: '2027-01-01', items: ['2026-11', '2026-10'].map(v => ready ? month(v, 'available', '9.00') : month(v, 'not_requested'))};
  });
  await f.open();
  await f.press({periodMake: 'month:2026-11'}); await f.press({periodMake: 'month:2026-10'});
  assert.equal(f.timers.length, 1);
  assert.ok(!f.node('periodContent').innerHTML.includes('data-period-make'));
  await f.tick();
  ready = true;
  await f.tick();
  assert.equal(f.calls.filter(c => c.method === 'POST').length, 2);
  assert.equal(f.node('periodContent').innerHTML.split('¥9.00').length, 3);
  assert.equal(f.timers.length, 0);
});

test('a failed check or a bill that does not open never stops the other bills', async () => {
  const states = {'month:2026-11': 'processing', 'month:2026-10': 'processing'};
  let openFails = true;
  const f = fixture((url, options) => {
    if (url.startsWith('/api/monthly-statement?')) return openFails ? new Error('offline') : {data: {publication: 'p'}};
    if (url.includes('/status')) { const s = states[decodeURIComponent(url.split('period=')[1])]; return s === 'fail' ? new Error('offline') : {state: s, message: 'm'}; }
    return {last: '2026-11-30', next_available: '2027-01-01', items: [...['2026-11', '2026-10'].map(v => states['month:' + v] === 'available' ? month(v, 'available', '9.00') : month(v, 'processing')), month('2026-09', 'available', '5.00')]};
  });
  await f.open();
  states['month:2026-11'] = 'available'; states['month:2026-10'] = 'fail';
  await f.tick();
  assert.ok(f.node('periodContent').innerHTML.includes('data-period-save="month:2026-11"'));
  await f.press({periodView: 'month:2026-09'});
  assert.equal(f.node('periodStatus').textContent, 'offline');
  assert.equal(f.timers.length, 1); // still following the other bill
  states['month:2026-10'] = 'available';
  await f.tick();
  assert.ok(f.node('periodContent').innerHTML.includes('data-period-save="month:2026-10"'));
  openFails = false;
  await f.press({periodView: 'month:2026-09'});
  assert.equal(f.node('periodContent').innerHTML, 'detail p');
});
