'use strict';
const assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const code = fs.readFileSync(path.join(__dirname, '../monitor/referral_terms.js'), 'utf8');
class Node {
  constructor(tag = '') { this.tag = tag; this.value = ''; this.hidden = true; this.disabled = false; this.textContent = ''; this.children = []; this.events = {}; this.elements = {}; this.dataset = {}; if (tag === 'select') Object.defineProperty(this, 'type', { get: () => 'select-one' }); }
  append(...items) { for (const item of items) { item.parent = this; this.children.push(item); } }
  replaceChildren(...items) { this.children = []; this.append(...items); }
  addEventListener(name, fn) { this.events[name] = fn; }
  emit(name) { return this.events[name]?.({ target: this, preventDefault() {} }); }
  reset() { for (const item of Object.values(this.elements)) item.value = ''; }
  remove() { const p = this.parent; p.children.splice(p.children.indexOf(this), 1); }
  querySelectorAll() { const out = []; for (const c of this.children) { if (['button', 'input', 'select'].includes(c.tag)) out.push(c); out.push(...c.querySelectorAll()); } return out; }
}
const flush = async () => { for (let i = 0; i < 35; i++) await Promise.resolve(); };
const agency = n => ({ id: n.repeat(32), name: 'Agency ' + n, enabled: true });
const ok = value => ({ ok: true, json: async () => value });
const view = (extra = {}) => ({ head_id: '', head_revision: '0', items: [], next: '0', actions: '18', person_id: 'author', synthetic: true, ...extra });
const period = { from: '2026-11-01', until: '', method: 'paid', rate_bps: '800', policy_ref: 'synthetic-policy', agreement_ref: 'synthetic-contract' };
const revision = (extra = {}) => ({ id: 'c'.repeat(32), agency_id: agency('a').id, revision: '1', base_revision: '0', person_id: 'author', intervals: [period], ...extra });
async function fixture(fetch) {
  const nodes = new Map(), events = {}; let n = 0;
  const get = id => { if (!nodes.has(id)) nodes.set(id, new Node()); return nodes.get(id); };
  for (const [id, fields] of [['terms-draft', ['evidence_ref', 'reason']], ['terms-decision', ['evidence_ref', 'reason']]]) { for (const name of fields) { get(id).elements[name] = new Node('input'); get(id).append(get(id).elements[name]); } get(id).append(new Node('button')); }
  vm.runInNewContext(code, { document: { getElementById: get, createElement: tag => new Node(tag), cookie: '__Host-monitor_referral_csrf=' + 'a'.repeat(64) }, window: { addEventListener: (e, fn) => { events[e] = fn; }, location: { reload() {} } }, fetch, crypto: { randomUUID: () => 'terms-' + (++n) } });
  await flush(); return { get, events };
}
const fields = f => f.get('terms-periods').children[0].children.slice(0, 6).map(label => label.children[0]);
const fill = f => { const p = fields(f); for (const [i, v] of ['2026-11-01', '', 'paid', '0.01', 'synthetic-policy', 'contract'].entries()) p[i].value = v; f.get('terms-draft').elements.evidence_ref.value = 'synthetic-evidence'; f.get('terms-draft').elements.reason.value = 'synthetic reason'; };
async function main() {
  let finish, body, posts = 0;
  const f = await fixture(async (url, opt) => {
    if (opt.method === 'POST') { posts++; body = JSON.parse(opt.body); return new Promise(resolve => { finish = resolve; }); }
    return ok(url.includes('/agencies?') ? { items: [agency('a'), agency('b')], next: '' } : view());
  });
  await f.get('terms-agencies').children[0].emit('click'); f.get('terms-add').emit('click'); fill(f);
  const pending = f.get('terms-draft').emit('submit'); await flush(); await f.get('terms-agencies').children[1].emit('click'); await f.get('terms-draft').emit('submit');
  assert.equal(posts, 1); assert.equal(body.expected_revision, '0'); assert.equal(JSON.parse(body.intervals)[0].rate_bps, '1'); assert.equal(f.get('terms-title').textContent, 'Agency a · 默认分成'); assert.equal(f.get('terms-agencies').children[1].disabled, true);
  finish(ok({ resource_id: 'c'.repeat(32) })); await pending; assert.match(f.get('terms-status').textContent, /尚未审批或生效/); assert.equal(f.get('terms-periods').children.length, 0);
  f.get('terms-add').emit('click'); fill(f); await f.get('terms-agencies').children[1].emit('click'); assert.equal(f.get('terms-periods').children.length, 0); assert.equal(f.get('terms-draft').elements.evidence_ref.value, '');

  let late;
  const raced = await fixture(async url => {
    if (url.includes('/agencies?')) return ok({ items: [agency('a'), agency('b')], next: '' });
    if (url.includes(agency('a').id)) return new Promise(resolve => { late = resolve; }); return ok(view());
  });
  const old = raced.get('terms-agencies').children[0].emit('click'); await flush(); await raced.get('terms-agencies').children[1].emit('click'); late(ok(view({ items: [revision()] }))); await old; assert.equal(raced.get('terms-history').children[0].textContent, '尚无规则版本。');

  const copy = await fixture(async url => {
    if (url.includes('/agencies?')) return ok({ items: [agency('a')], next: '' });
    if (url.includes('/term-revisions/')) return ok(revision({ approval: { state: 'approved', person_id: 'approver' } }));
    return ok(view({ head_id: 'c'.repeat(32), head_revision: '1', items: [revision()] }));
  });
  await copy.get('terms-agencies').children[0].emit('click'); await copy.get('terms-copy').emit('click'); assert.equal(fields(copy)[3].value, '8'); assert.equal(copy.get('terms-draft').elements.evidence_ref.value, '');
  await copy.get('terms-history').children[0].emit('click'); assert.equal(copy.get('terms-approve').hidden, true); assert.equal(copy.get('terms-activate').hidden, true); // Stale base is never eligible.
  const readonly = await fixture(async url => ok(url.includes('/agencies?') ? { items: [agency('a')], next: '' } : view({ actions: '0', items: [revision()] })));
  await readonly.get('terms-agencies').children[0].emit('click'); assert.equal(readonly.get('terms-draft').hidden, true);

  let attempts = 0;
  const lost = await fixture(async (url, opt) => { if (opt.method === 'POST') { attempts++; throw Error('lost'); } return ok(url.includes('/agencies?') ? { items: [agency('a')], next: '' } : view()); });
  await lost.get('terms-agencies').children[0].emit('click'); await lost.get('terms-draft').emit('submit'); await lost.get('terms-draft').emit('submit'); assert.equal(attempts, 1); assert.match(lost.get('terms-status').textContent, /操作号/); assert.equal(lost.get('terms-agencies').children[0].disabled, true);

  let afterExit;
  const exited = await fixture(async (url, opt) => opt.method === 'POST' ? new Promise(resolve => { afterExit = resolve; }) : ok(url.includes('/agencies?') ? { items: [agency('a')], next: '' } : view()));
  await exited.get('terms-agencies').children[0].emit('click'); const writing = exited.get('terms-draft').emit('submit'); await flush(); exited.events.pagehide(); afterExit(ok({ resource_id: 'c'.repeat(32) })); await writing; assert.equal(exited.get('terms-panel').hidden, true); assert.equal(exited.get('terms-history').children.length, 0);

  const zero = await fixture(async url => ok(url.includes('/agencies?') ? { items: [agency('a')], next: '' } : view()));
  await zero.get('terms-agencies').children[0].emit('click'); zero.get('terms-add').emit('click'); fill(zero); fields(zero)[3].value = ''; await zero.get('terms-draft').emit('submit'); assert.match(zero.get('terms-status').textContent, /比例请填/);
  console.log(JSON.stringify({ ok: true, scenarios: ['exact decimal to BPS', 'write locks switch and duplicate', 'switch clears draft', 'late read ignored', 'copy current without old evidence', 'stale-base and readonly controls hidden', 'uncertain result blocks retry', 'pagehide suppresses late success', 'missing percentage is not zero'] }));
}
main().catch(e => { console.error(e); process.exitCode = 1; });
