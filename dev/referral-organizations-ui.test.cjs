'use strict';
const assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const code = fs.readFileSync(path.join(__dirname, '../monitor/referral_organizations.js'), 'utf8');
class Node {
  constructor(tag = '') { this.tag = tag; this.value = ''; this.hidden = true; this.disabled = false; this.children = []; this.events = {}; this.elements = {}; this.textContent = ''; if (tag === 'select') { Object.defineProperty(this, 'type', { get: () => 'select-one' }); let selected = ''; Object.defineProperty(this, 'value', { get: () => selected, set: v => { selected = this.children.some(c => c.value === v) ? v : ''; } }); } }
  append(...items) { for (const i of items) { i.parent = this; this.children.push(i); } }
  replaceChildren(...items) { this.children = []; this.append(...items); }
  addEventListener(name, fn) { this.events[name] = fn; }
  emit(name) { return this.events[name]?.({ target: this, preventDefault() {} }); }
  reset() { for (const n of Object.values(this.elements)) n.value = ''; }
  remove() { this.parent.children.splice(this.parent.children.indexOf(this), 1); }
  querySelectorAll() { const out = []; for (const c of this.children) { if (['button', 'input', 'select'].includes(c.tag)) out.push(c); out.push(...c.querySelectorAll()); } return out; }
}
const flush = async () => { for (let i = 0; i < 40; i++) await Promise.resolve(); };
const agency = n => ({ id: n.repeat(32), name: 'Agency ' + n, enabled: true });
const org = { id: 'd'.repeat(32), organization_id: 'e'.repeat(32), name: 'Customer', directory_epoch: 'd1', source_group_id: '17', revision: '1', members: ['1'] };
const rights = { actions: '18', person_id: 'author', synthetic: true };
const view = { ...rights, head_revision: '0', head_id: '', next: '0', items: [] };
const snapshot = { source_group_id: '17', digest: 'f'.repeat(64), directory_epoch: 'd1', members: ['1'], name: 'Customer' };
const ok = value => ({ ok: true, json: async () => value });
async function fixture(custom,search='') {
  const nodes = new Map(), events = {}; let seq = 0;
  const get = id => { if (!nodes.has(id)) nodes.set(id, new Node()); return nodes.get(id); };
  for (const [id, fields] of [['org-observe', ['group_id', 'evidence_ref', 'reason']], ['org-propose', ['evidence_ref', 'reason']], ['org-decision', ['evidence_ref', 'reason']]]) for (const name of fields) { const input = new Node('input'); get(id).elements[name] = input; get(id).append(input); }
  get('org-kind').value = 'assignment';
  const fetch = async (url, opt) => {
    const value = await custom?.(url, opt); if (value !== undefined) return value;
    if (url.includes('/agencies?')) return ok({ items: [agency('a'), agency('b')], next: '' });
    if (url.includes('/default-terms')) return ok(rights);
    if (url.includes('/organizations?')) return ok({ items: [org], next: '' });
    if (url.includes('/organization-versions/')) return ok(org);
    if (url.includes('/organization-source/')) return ok(snapshot);
    if (url.includes('/timelines?')) return ok(view);
    throw Error('unexpected test request ' + url);
  };
  vm.runInNewContext(code, { document: { getElementById: get, createElement: tag => new Node(tag), cookie: '__Host-monitor_referral_csrf=' + 'a'.repeat(64) }, window: { addEventListener: (name, fn) => { events[name] = fn; }, location: { search,reload() {} } }, fetch, crypto: { randomUUID: () => 'org-command-' + (++seq) }, URLSearchParams }); await flush(); return { get, events };
}
async function select(f) { await f.get('org-agencies').children[0].emit('click'); await f.get('org-list').children[0].emit('click'); }
function fill(f) { f.get('org-add').emit('click'); const inputs = f.get('org-periods').children[0].children.slice(0, 6).map(n => n.children[0]); for (const [i, v] of ['2026-11-01', '2026-12-01', agency('a').id, 'agreement', 'renumber-policy', 'renewal-policy'].entries()) inputs[i].value = v; f.get('org-propose').elements.evidence_ref.value = 'business-proof'; f.get('org-propose').elements.reason.value = 'explicit dates'; }
async function main() {
  const real=await fixture(async url=>url.includes('/default-terms')?ok({...rights,synthetic:false,business_enabled:true}):undefined,'?group_id=17');await real.get('org-agencies').children[0].emit('click');assert.equal(real.get('org-observe').elements.group_id.value,'17');assert.equal(real.get('org-observe').hidden,false,'registered real mode should expose authorized business controls');
  let finish, body, posts = 0, refresh, refreshing = false;
  const f = await fixture(async (url, opt) => {
    if (opt.method === 'POST') { posts++; body = JSON.parse(opt.body); return new Promise(resolve => { finish = resolve; }); }
    if (refreshing && url.includes('/timelines?')) return new Promise(resolve => { refresh = resolve; });
  });
  await select(f); fill(f); const writing = f.get('org-propose').emit('submit'); await flush(); await f.get('org-agencies').children[1].emit('click'); await f.get('org-propose').emit('submit'); assert.equal(posts, 1); assert.equal(body.organization_id, org.organization_id); assert.equal(JSON.parse(body.directory_versions)[org.organization_id], org.id); assert.equal(JSON.parse(body.intervals)[0].renewal_ref, 'renewal-policy');
  refreshing = true; finish(ok({ resource_id: 'c'.repeat(32) })); await flush(); assert.equal(f.get('org-agencies').children[1].disabled, true); await f.get('org-agencies').children[1].emit('click'); refresh(ok(view)); await writing; assert.match(f.get('org-status').textContent, /尚未审批或生效/); assert.equal(f.get('org-title').textContent, 'Agency a');
  refreshing = false; fill(f); await f.get('org-agencies').children[1].emit('click'); assert.equal(f.get('org-periods').children.length, 0); assert.equal(f.get('org-propose').elements.evidence_ref.value, '');

  let late;
  const preview = await fixture(async url => { if (url.includes('/organization-source/')) return new Promise(resolve => { late = resolve; }); });
  await select(preview); preview.get('org-observe').elements.group_id.value = '17'; const old = preview.get('org-preview').emit('click'); await flush(); preview.get('org-observe').elements.group_id.value = '18'; preview.get('org-observe').elements.group_id.emit('input'); preview.get('org-observe').elements.group_id.value = '17'; preview.get('org-observe').elements.group_id.emit('input'); late(ok(snapshot)); await old; assert.equal(preview.get('org-save-observation').disabled, true); assert.equal(preview.get('org-preview-summary').textContent, '');

  let observations = 0;
  const observe = await fixture(async (url, opt) => { if (opt.method === 'POST') { observations++; const b = JSON.parse(opt.body); assert.equal(b.expected_revision, '1'); assert.equal(b.expected_digest, snapshot.digest); assert.equal(b.intervals, undefined); return ok({ resource_id: org.id }); } });
  await select(observe); await observe.get('org-preview').emit('click'); assert.equal(observations, 0); await observe.get('org-observe').emit('submit'); assert.equal(observations, 1); assert.match(observe.get('org-status').textContent, /没有自动创建历史成员/);

  let attempts = 0;
  const lost = await fixture(async (url, opt) => { if (opt.method === 'POST') { attempts++; throw Error('lost'); } }); await select(lost); fill(lost); await lost.get('org-propose').emit('submit'); await lost.get('org-propose').emit('submit'); assert.equal(attempts, 1); assert.match(lost.get('org-status').textContent, /操作号/); assert.equal(lost.get('org-agencies').children[0].disabled, true);

  let afterExit;
  const exited = await fixture(async (url, opt) => opt.method === 'POST' ? new Promise(resolve => { afterExit = resolve; }) : undefined); await select(exited); fill(exited); const pending = exited.get('org-propose').emit('submit'); await flush(); exited.events.pagehide(); afterExit(ok({ resource_id: 'c'.repeat(32) })); await pending; assert.equal(exited.get('org-business').hidden, true); assert.equal(exited.get('org-history').children.length, 0);

  const readonly = await fixture(async url => url.includes('/default-terms') ? ok({ ...rights, actions: '0' }) : undefined); await select(readonly); assert.equal(readonly.get('org-observe').hidden, true); assert.equal(readonly.get('org-propose').hidden, true);

  const hiddenAgency = 'c'.repeat(32), oldRevision = { id: 'f'.repeat(32), kind: 'assignment', organization_id: org.organization_id, agency_id: '', user_id: '0', base_revision: '0', revision: '1', person_id: 'author', intervals: [{ from: '2026-11-01', until: '', agency_id: hiddenAgency, agreement_ref: 'agreement', renumber_ref: 'renumber', renewal_ref: 'renewal' }], directory_versions: { [org.organization_id]: org.id } };
  const copied = await fixture(async url => url.includes('/timelines?') ? ok({ ...view, head_id: oldRevision.id, head_revision: '1' }) : url.includes('/term-revisions/') ? ok(oldRevision) : undefined); await select(copied); await copied.get('org-copy').emit('click'); assert.equal(copied.get('org-periods').children[0].children[2].children[0].value, hiddenAgency);
  console.log(JSON.stringify({ ok: true, scenarios: ['typed payload pins observed directory', 'write and refresh lock switch/duplicate', 'agency switch clears draft', 'edited-and-restored group cancels old preview', 'directory observation does not auto-adopt history', 'uncertain result blocks retry', 'page exit ignores late success', 'read-only hides writes', 'unloaded historical agency never turns into direct'] }));
}
main().catch(e => { console.error(e); process.exitCode = 1; });
