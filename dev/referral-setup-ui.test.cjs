'use strict';
const assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const code = fs.readFileSync(path.join(__dirname, '../monitor/referral_setup.js'), 'utf8');
class Node {
  constructor() { this.value = ''; this.hidden = true; this.disabled = false; this.textContent = ''; this.children = []; this.events = {}; this.elements = {}; this.buttons = []; }
  append(...items) { this.children.push(...items); }
  replaceChildren(...items) { this.children = items; }
  addEventListener(name, fn) { this.events[name] = fn; }
  emit(name) { return this.events[name]?.({ target: this, preventDefault() {} }); }
  reset() { for (const item of Object.values(this.elements)) item.value = ''; }
  querySelectorAll() { return this.buttons; }
  showModal() { this.open = true; }
  close() { this.open = false; }
}
const flush = async () => { for (let i = 0; i < 30; i++) await Promise.resolve(); };
const root = n => ({ id: n.repeat(32), site_id: 'synthetic', source_epoch: 'e1', actions: '83', max_cases: '4', valid_until: '1799000000' });
const proposal = { id: 'c'.repeat(32), mandate_id: 'a'.repeat(32), name: 'Agency A', state: 'proposed', revision: '1', agency_id: '' };
const ok = value => ({ ok: true, json: async () => value });
async function fixture(fetch) {
  const nodes = new Map(), events = {}; let key = 0;
  const get = id => { if (!nodes.has(id)) nodes.set(id, new Node()); return nodes.get(id); };
  for (const [id, fields] of [['setup-propose', ['business_ref', 'name', 'evidence_ref', 'reason']], ['setup-approve', ['kind', 'target_id', 'evidence_ref', 'reason']], ['setup-command', ['reason']]]) { for (const name of fields) get(id).elements[name] = new Node(); get(id).buttons = [new Node()]; }
  get('setup-approve').elements.target_id = get('setup-target');
  class FormData { constructor(f) { this.f = f; } *[Symbol.iterator]() { for (const [k, v] of Object.entries(this.f.elements)) if (!v.disabled) yield [k, v.value]; } }
  vm.runInNewContext(code, { document: { getElementById: get, createElement: () => new Node(), cookie: '__Host-monitor_referral_csrf=' + 'b'.repeat(64) }, window: { addEventListener: (name, fn) => { events[name] = fn; }, prompt: () => 'verified withdrawal' }, fetch, FormData, crypto: { randomUUID: () => 'setup-command-' + (++key) } });
  await flush(); return { get, events };
}
async function main() {
  let finish, body, posts = 0;
  const f = await fixture(async (url, options) => {
    if (options.method === 'POST') { posts++; body = JSON.parse(options.body); return new Promise(resolve => { finish = resolve; }); }
    if (url.includes('/setup-mandates?')) return ok({ items: [root('a'), root('b')], next: '' });
    if (url.includes('/cases')) return ok({ items: [proposal] });
    return ok({ case: proposal, actions: '83', members: [], approvals: [] });
  });
  await f.get('setup-mandates').children[0].emit('click');
  f.get('setup-propose').elements.business_ref.value = 'for-A'; f.get('setup-propose').elements.name.value = 'A';
  await f.get('setup-mandates').children[1].emit('click');
  assert.equal(f.get('setup-propose').elements.business_ref.value, '');
  assert.equal(f.get('setup-propose').elements.name.value, '');
  f.get('setup-propose').elements.business_ref.value = 'B'; f.get('setup-propose').elements.name.value = 'B';
  const writing = f.get('setup-propose').emit('submit'); await flush(); await f.get('setup-mandates').children[0].emit('click'); await f.get('setup-propose').emit('submit');
  assert.equal(posts, 1); assert.equal(body.expected_revision, '0'); assert.equal(f.get('setup-mandates').children[0].disabled, true);
  finish(ok({ resource_id: proposal.id })); await writing; assert.match(f.get('setup-status').textContent, /尚未建档/);

  const empty = await fixture(async () => ok({ items: [], next: '' })); assert.equal(empty.get('setup-propose').hidden, true); assert.match(empty.get('setup-status').textContent, /不会从空目录推导/);

  let late;
  const raced = await fixture(async url => {
    if (url.includes('/setup-mandates?')) return ok({ items: [root('a'), root('b')], next: '' });
    if (url.includes('/setup-mandates/' + root('a').id)) return new Promise(resolve => { late = resolve; });
    return ok({ items: [] });
  });
  const first = raced.get('setup-mandates').children[0].emit('click'); await flush(); await raced.get('setup-mandates').children[1].emit('click'); late(ok({ items: [proposal] })); await first; assert.equal(raced.get('setup-cases').children.length, 0);

  let tries = 0;
  const lost = await fixture(async (url, options) => {
    if (options.method === 'POST') { tries++; throw new Error('lost response'); }
    return ok(url.includes('/setup-mandates?') ? { items: [root('a')], next: '' } : { items: [] });
  });
  await lost.get('setup-mandates').children[0].emit('click'); await lost.get('setup-propose').emit('submit'); await lost.get('setup-propose').emit('submit'); assert.equal(tries, 1); assert.match(lost.get('setup-status').textContent, /操作号/);

  let grantBody;
  const member = { id: 'd'.repeat(32), person_id: 'person-one', user_id: '101', grant_revision: '7', credential_revision: '8' };
  const created = { ...proposal, state: 'created', revision: '3', agency_id: 'f'.repeat(32) };
  const approved = await fixture(async (url, options) => {
    if (options.method === 'POST') { grantBody = JSON.parse(options.body); return ok({ resource_id: 'e'.repeat(32) }); }
    if (url.includes('/setup-mandates?')) return ok({ items: [root('a')], next: '' });
    if (url.includes('/cases')) return ok({ items: [created] });
    return ok({ case: created, members: [member], actions: '83', approvals: [] });
  });
  await approved.get('setup-mandates').children[0].emit('click'); await approved.get('setup-cases').children[0].emit('click'); approved.get('setup-target').value = member.id; await approved.get('setup-approve').emit('submit');
  assert.equal(grantBody.kind, 'scope'); assert.equal(grantBody.target_id, member.id); assert.equal(grantBody.expected_case_revision, '3'); assert.equal(grantBody.expected_grant, '7'); assert.equal(grantBody.expected_credential, '8'); assert.equal(grantBody.capabilities, undefined); assert.match(approved.get('setup-status').textContent, /尚未执行/);

  let afterExit;
  const exited = await fixture(async (url, options) => options.method === 'POST' ? new Promise(resolve => { afterExit = resolve; }) : ok(url.includes('/setup-mandates?') ? { items: [root('a')], next: '' } : { items: [] }));
  await exited.get('setup-mandates').children[0].emit('click'); const pending = exited.get('setup-propose').emit('submit'); await flush(); exited.events.pagehide(); afterExit(ok({ resource_id: proposal.id })); await pending; assert.equal(exited.get('setup-detail').hidden, true); assert.equal(exited.get('setup-cases').children.length, 0);
  console.log(JSON.stringify({ ok: true, scenarios: ['switch clears proposal', 'pending write prevents switch/duplicate', 'empty grant cannot imply power', 'late read ignored', 'uncertain command not retried', 'first grant binds exact target versions without action changes', 'late success after exit not rendered'] }));
}
main().catch(e => { console.error(e); process.exitCode = 1; });
