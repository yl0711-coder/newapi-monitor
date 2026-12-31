'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const script = fs.readFileSync(path.join(__dirname, '../monitor/referral_admin.js'), 'utf8');
class Element {
  constructor(tag = '') { this.tag = tag; this.children = []; this.events = {}; this.hidden = false; this.disabled = false; this.value = ''; this.textContent = ''; this.elements = { recipient_proof: { value: '', required: false }, reason: { value: '' } }; this.formdata = {}; }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  addEventListener(name, fn) { this.events[name] = fn; }
  querySelector(tag) { if (!this.button) this.button = new Element(tag); return this.button; }
  reset() { for (const x of Object.values(this.elements)) x.value = ''; this.formdata = {}; }
  showModal() { this.open = true; }
  close() { this.open = false; }
  emit(name) { return this.events[name]?.({ target: this, preventDefault() {} }); }
}
const flush = async () => { for (let i = 0; i < 10; i++) await Promise.resolve(); };
async function fixture(fetcher) {
  const nodes = new Map(), events = {}, timers = new Map(); let seq = 0;
  const get = id => { if (!nodes.has(id)) nodes.set(id, new Element()); return nodes.get(id); };
  class FormData { constructor(form) { this.form = form; } *[Symbol.iterator]() { yield* Object.entries(this.form.formdata); } }
  vm.runInNewContext(script, { document: { getElementById: get, createElement: tag => new Element(tag), cookie: '__Host-monitor_referral_csrf=' + 'b'.repeat(64) }, window: { addEventListener: (name, fn) => { events[name] = fn; } }, fetch: fetcher, crypto: { randomUUID: () => 'test-command-' + (++seq) }, FormData, setTimeout: fn => { timers.set(seq + 100, fn); return seq + 100; }, clearTimeout: id => timers.delete(id), console });
  await flush(); return { get, events, timers };
}
const response = (value, ok = true) => ({ ok, json: async () => value });
const agencies = [{ id: 'b'.repeat(32), name: '代理甲', enabled: true, revision: '1' }, { id: 'd'.repeat(32), name: '代理乙', enabled: true, revision: '1' }];
async function main() {
  let post = 0, reads = 0;
  const app = await fixture(async (url, options) => {
    if (url.includes('/agencies?')) return response({ items: agencies, next: '' });
    if (options.method === 'POST') { post++; assert.equal(options.headers['X-Referral-CSRF'], 'b'.repeat(64)); assert.equal(JSON.parse(options.body).expected_agency_revision, '1'); return response({ principal_id: 'c'.repeat(32), activation_token: 'e'.repeat(64), expires_at: '1798089000', replayed: false }); }
    if (++reads === 2) throw new Error('refresh failed after confirmed POST');
    return response({ items: [], next: '' });
  });
  await app.get('referral-agencies').children[0].emit('click');
  app.get('referral-create').formdata = { login: 'partner-one', recipient_proof: 'verified', reason: 'opening' };
  await app.get('referral-create').emit('submit');
  assert.equal(post, 1); assert.equal(app.get('referral-secret').value, 'e'.repeat(64)); assert.equal(app.get('referral-delivery').hidden, false); assert.match(app.get('referral-status').textContent, /账号已开通；列表刷新失败/);
  app.events.pagehide(); assert.equal(app.get('referral-secret').value, '');

  let resolveA;
  const race = await fixture(async url => {
    if (url.includes('/agencies?')) return response({ items: agencies, next: '' });
    if (url.includes(agencies[0].id)) return new Promise(resolve => { resolveA = resolve; });
    return response({ items: [{ id: 'f'.repeat(32), login: '<img onerror=bad()>-agent-b', enabled: true, activated: false, credential_revision: '1' }], next: '' });
  });
  const first = race.get('referral-agencies').children[0].emit('click'); await flush();
  await race.get('referral-agencies').children[1].emit('click');
  resolveA(response({ items: [{ id: 'c'.repeat(32), login: 'late-agent-a', enabled: true, activated: false, credential_revision: '1' }], next: '' })); await first;
  assert.match(race.get('referral-agency-name').textContent, /代理乙/);
  const row = race.get('referral-accounts').children[0]; assert.equal(row.children[0].textContent, '<img onerror=bad()>-agent-b'); assert.equal(row.children[0].children.length, 0);

  let attempts = 0;
  const lost = await fixture(async (url, options) => {
    if (url.includes('/agencies?')) return response({ items: agencies, next: '' });
    if (options.method === 'POST') { attempts++; throw new Error('response lost'); }
    return response({ items: [], next: '' });
  });
  await lost.get('referral-agencies').children[0].emit('click');
  const form = lost.get('referral-create'); form.formdata = { login: 'agent-one', recipient_proof: 'verified', reason: 'opening' };
  await form.emit('submit'); await form.emit('submit'); assert.equal(attempts, 1); assert.equal(form.querySelector('button').disabled, true); assert.match(lost.get('referral-status').textContent, /操作结果不明/);

  let switchedPosts = 0;
  const switched = await fixture(async (url, options) => {
    if (url.includes('/agencies?')) return response({ items: agencies, next: '' });
    if (options.method === 'POST') { switchedPosts++; return response({}); }
    return response({ items: [], next: '' });
  });
  await switched.get('referral-agencies').children[0].emit('click');
  const switchedForm = switched.get('referral-create');
  switchedForm.formdata = { login: 'account-for-a', recipient_proof: 'proof-for-a', reason: 'open-for-a' };
  await switched.get('referral-agencies').children[1].emit('click');
  assert.deepEqual(switchedForm.formdata, {}, 'A draft must not move to B');
  assert.equal(switchedPosts, 0);

  let completeWrite;
  const delayed = await fixture(async (url, options) => {
    if (url.includes('/agencies?')) return response({ items: agencies, next: '' });
    if (options.method === 'POST') return new Promise(resolve => { completeWrite = resolve; });
    return response({ items: [], next: '' });
  });
  await delayed.get('referral-agencies').children[0].emit('click');
  delayed.get('referral-create').formdata = { login: 'account-a', recipient_proof: 'proof-a', reason: 'opening-a' };
  const pending = delayed.get('referral-create').emit('submit'); await flush();
  await delayed.get('referral-agencies').children[1].emit('click');
  assert.match(delayed.get('referral-agency-name').textContent, /代理甲/, 'in-flight writes must prevent switching even if the handler is invoked');
  assert.equal(delayed.get('referral-agencies').children[1].disabled, true);
  completeWrite(response({ activation_token: 'e'.repeat(64), expires_at: '1798089000' })); await pending;
  assert.equal(delayed.get('referral-secret').value, 'e'.repeat(64));
  await delayed.get('referral-agencies').children[1].emit('click');
  assert.equal(delayed.get('referral-secret').value, '');
  assert.match(delayed.get('referral-agency-name').textContent, /代理乙/);

  for (const denied of ['denied', 'unavailable']) {
    let deniedPosts = 0;
    const readonly = await fixture(async (url, options) => {
      if (url.includes('/agencies?')) return response({ items: agencies, next: '' });
      if (options.method === 'POST') { deniedPosts++; return response({}); }
      if (denied === 'unavailable') throw new Error('fixture read failure');
      return response({ code: 'DENIED', error: '无账号管理权' }, false);
    });
    await readonly.get('referral-agencies').children[0].emit('click');
    assert.equal(readonly.get('referral-create-section').hidden, true);
    assert.equal(readonly.get('referral-create').querySelector('button').disabled, true);
    await readonly.get('referral-create').emit('submit'); assert.equal(deniedPosts, 0);
  }

  for (const operation of ['reset', 'disable', 'enable']) {
    let done, writes = 0;
    const mutate = await fixture(async (url, options) => {
      if (url.includes('/agencies?')) return response({ items: agencies, next: '' });
      if (options.method === 'POST') { writes++; return new Promise(resolve => { done = resolve; }); }
      return response({ items: [{ id: 'f'.repeat(32), login: 'a-account', enabled: operation !== 'enable', activated: true, credential_revision: '1' }], next: '' });
    });
    await mutate.get('referral-agencies').children[0].emit('click');
    const row = mutate.get('referral-accounts').children[0];
    await row.children[operation === 'reset' ? 2 : 3].emit('click');
    const command = mutate.get('referral-command'); command.elements.reason.value = 'approved'; command.elements.recipient_proof.value = 'proof-a';
    const running = command.emit('submit'); await flush();
    await command.emit('submit'); await mutate.get('referral-agencies').children[1].emit('click');
    assert.equal(writes, 1); assert.match(mutate.get('referral-agency-name').textContent, /代理甲/);
    done(response({ activation_token: operation === 'reset' ? 'e'.repeat(64) : undefined, expires_at: '1798089000' })); await running;
    assert.equal(mutate.get('referral-action').open, false);
  }

  let afterExit;
  const exited = await fixture(async (url, options) => {
    if (url.includes('/agencies?')) return response({ items: agencies, next: '' });
    if (options.method === 'POST') return new Promise(resolve => { afterExit = resolve; });
    return response({ items: [], next: '' });
  });
  await exited.get('referral-agencies').children[0].emit('click');
  exited.get('referral-create').formdata = { login: 'a-account', recipient_proof: 'proof', reason: 'opening' };
  const exiting = exited.get('referral-create').emit('submit'); await flush(); exited.events.pagehide();
  afterExit(response({ activation_token: 'e'.repeat(64), expires_at: '1798089000' })); await exiting;
  assert.equal(exited.get('referral-secret').value, '');
  assert.equal(exited.get('referral-delivery').hidden, true);

  console.log(JSON.stringify({ ok: true, scenarios: ['confirmed write retains delivery on refresh failure', 'page exit clears secret', 'late agency read discarded and text escaped', 'uncertain write not retried', 'agency switch clears draft', 'pending create prevents switch', 'read-only or unavailable hides writes', 'reset/disable/enable prevent switch and duplicate write', 'late success after exit cannot restore secret'] }));
}
main().catch(e => { console.error(e); process.exitCode = 1; });
