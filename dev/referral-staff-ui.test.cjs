'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const code = fs.readFileSync(path.join(__dirname, '../monitor/referral_staff.js'), 'utf8');
const flush = async () => { for (let i = 0; i < 15; i++) await Promise.resolve(); };
class Node {
  constructor() { this.value = ''; this.textContent = ''; this.hidden = true; this.disabled = false; this.events = {}; this.children = []; this.buttons = []; this.elements = {}; }
  append(...items) { this.children.push(...items); }
  replaceChildren(...items) { this.children = items; }
  addEventListener(name, fn) { this.events[name] = fn; }
  emit(name) { return this.events[name]?.({ target: this, preventDefault() {} }); }
  reset() { for (const item of Object.values(this.elements)) item.value = ''; }
  querySelectorAll(kind) { return kind === 'button' ? this.buttons : this.children; }
}
const ok = value => ({ ok: true, json: async () => value });
const denied = () => ({ ok: false, json: async () => ({ code: 'DENIED', error: '无此授权' }) });
const person = (id, uid) => ({ id: id.repeat(32), site_id: 'synthetic', source_epoch: 'e1', user_id: uid, person_id: 'fixture-' + uid, enabled: true, grant_revision: '3', credential_revision: '4', capabilities: '3', valid_from: '1798000000', valid_until: '1798100000', agencies: ['b'.repeat(32)] });
async function fixture(fetch) {
  const nodes = new Map(), events = {}; let key = 0;
  const get = id => { if (!nodes.has(id)) nodes.set(id, new Node()); return nodes.get(id); };
  get('staff-mode').value = 'approve';
  for (const [form, fields] of [['staff-approve', ['agency_ids', 'valid_from', 'valid_until', 'enabled', 'evidence_ref', 'reason']], ['staff-lookup', ['approval_id']], ['staff-execute', ['reason']]]) {
    for (const name of fields) get(form).elements[name] = new Node();
    get(form).buttons = [new Node()];
  }
  for (const value of [1, 2, 4, 8, 16, 32, 64, 128, 256]) { const n = new Node(); n.value = String(value); n.checked = false; get('staff-capabilities').children.push(n); }
  class FormData { constructor(form) { this.form = form; } *[Symbol.iterator]() { for (const [k, v] of Object.entries(this.form.elements)) yield [k, v.value]; } }
  vm.runInNewContext(code, { document: { getElementById: get, createElement: () => new Node(), cookie: '__Host-monitor_referral_csrf=' + 'b'.repeat(64) }, window: { addEventListener: (name, fn) => { events[name] = fn; } }, FormData, fetch, crypto: { randomUUID: () => 'staff-command-' + (++key) } });
  await flush(); return { get, events };
}
async function main() {
  let finish, sent;
  const rows = [person('c', '103'), person('d', '104')];
  const f = await fixture(async (url, options) => {
    if (options.method === 'POST') { sent = { url, body: JSON.parse(options.body), key: options.headers['Idempotency-Key'] }; return new Promise(resolve => { finish = resolve; }); }
    return ok({ items: rows, next: '' });
  });
  await f.get('staff-load').emit('click'); await f.get('staff-list').children[0].emit('click');
  const form = f.get('staff-approve'); form.elements.evidence_ref.value = 'signed-proof'; form.elements.reason.value = 'approved change';
  const pending = form.emit('submit'); await flush();
  await f.get('staff-list').children[1].emit('click'); await form.emit('submit');
  assert.match(f.get('staff-target').textContent, /103/); assert.equal(sent.body.expected_grant, '3'); assert.equal(sent.body.expected_credential, '4'); assert.equal(sent.body.capabilities, '3'); assert.ok(sent.url.includes(rows[0].id));
  assert.equal(f.get('staff-list').children[1].disabled, true);
  finish(ok({ approval_id: 'e'.repeat(32) })); await pending;
  assert.match(f.get('staff-status').textContent, /尚未执行/);
  assert.equal(f.get('staff-lookup').elements.approval_id.value, 'e'.repeat(32));
  assert.equal(f.get('staff-execute').hidden, true);

  const readOnly = await fixture(async () => denied()); await readOnly.get('staff-load').emit('click');
  assert.equal(readOnly.get('staff-editor').hidden, true); assert.equal(readOnly.get('staff-checker').hidden, true);

  let attempts = 0;
  const uncertain = await fixture(async (url, options) => {
    if (options.method === 'POST') { attempts++; throw new Error('lost response'); }
    return ok({ items: rows, next: '' });
  });
  await uncertain.get('staff-load').emit('click'); await uncertain.get('staff-list').children[0].emit('click');
  await uncertain.get('staff-approve').emit('submit'); await uncertain.get('staff-approve').emit('submit');
  assert.equal(attempts, 1); assert.match(uncertain.get('staff-status').textContent, /操作号/);

  let returnApproval;
  const stale = await fixture(async url => url.includes('/staff-directory/') ? ok({ items: rows, next: '' }) : new Promise(resolve => { returnApproval = resolve; }));
  await stale.get('staff-load').emit('click'); stale.get('staff-lookup').elements.approval_id.value = 'e'.repeat(32);
  const lookup = stale.get('staff-lookup').emit('submit'); await flush(); await stale.get('staff-list').children[1].emit('click');
  returnApproval(ok({ id: 'e'.repeat(32), state: 'approved' })); await lookup;
  assert.equal(stale.get('staff-execute').hidden, true); assert.equal(stale.get('staff-approval-content').textContent, '');

  let exitDone;
  const exited = await fixture(async (url, options) => options.method === 'POST' ? new Promise(resolve => { exitDone = resolve; }) : ok({ items: rows, next: '' }));
  await exited.get('staff-load').emit('click'); await exited.get('staff-list').children[0].emit('click'); const writing = exited.get('staff-approve').emit('submit'); await flush(); exited.events.pagehide(); exitDone(ok({ approval_id: 'e'.repeat(32) })); await writing;
  assert.equal(exited.get('staff-checker').hidden, true); assert.equal(exited.get('staff-lookup').elements.approval_id.value, '');

  for (const mode of ['approve', 'grant']) {
    const view = await fixture(async url => url.includes('/staff-directory/') ? ok({ items: rows, next: '' }) : ok({ id: 'e'.repeat(32), state: 'approved' }));
    view.get('staff-mode').value = mode; await view.get('staff-load').emit('click'); view.get('staff-lookup').elements.approval_id.value = 'e'.repeat(32); await view.get('staff-lookup').emit('submit');
    assert.equal(view.get('staff-apply').hidden, mode !== 'grant'); assert.equal(view.get('staff-revoke').hidden, mode !== 'approve');
    assert.equal(view.get('staff-execute').hidden, false);
  }
  console.log(JSON.stringify({ ok: true, scenarios: ['approval is not application and retains expected versions', 'pending write prevents target switch and duplicate', 'denied directory hides operations', 'uncertain write not retried', 'late detail cannot replace new target', 'late write after exit not rendered', 'approval and execution actions separated'] }));
}
main().catch(e => { console.error(e); process.exitCode = 1; });
