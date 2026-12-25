'use strict';
const assert = require('node:assert/strict'), fs = require('node:fs'), vm = require('node:vm'), path = require('node:path');
const code = fs.readFileSync(path.join(__dirname, '../monitor/referral_imports.js'), 'utf8');
class Node {
 constructor() { this.value = ''; this.textContent = ''; this.hidden = true; this.disabled = true; this.events = {}; this.children = []; }
 addEventListener(k, f) { this.events[k] = f; }
 append(n) { this.children.push(n); if (!this.value) this.value = n.value; }
 replaceChildren() { this.children = []; this.value = ''; }
 emit(k) { return this.events[k]?.({preventDefault() {}}); }
}
const flush = async () => { for (let i = 0; i < 30; i++) await Promise.resolve(); };
const ok = data => ({ok: true, json: async () => data});
async function fixture(fetch, can = true) {
 const nodes = new Map(), events = {};
 const el = id => { if (!nodes.has(id)) nodes.set(id, new Node()); return nodes.get(id); };
 const wrapped = (url, opt) => url.endsWith('/import-sources') ? Promise.resolve(ok({items: [{source_ref: 'approved', month: '2026-11', basis: 'fixed-close', can_import: can, agency_id:'agency',agency_name:'代理甲',version:'定稿第2版'}]})) : fetch(url, opt);
 vm.runInNewContext(code, {document: {getElementById: el, createElement: () => new Node(), cookie: '__Host-monitor_referral_csrf=' + 'a'.repeat(64)}, window: {addEventListener: (k, f) => { events[k] = f; }}, location: {reload() {}}, crypto: {randomUUID: () => 'operation-one'}, fetch: wrapped});
 await flush(); el('import-reason').value = 'approved test';
 return {el, events};
}
(async () => {
 let finish, posts = 0, gets = 0;
 const f = await fixture(async (url, opt) => { if (opt.method === 'POST') { posts++; return new Promise(resolve => { finish = resolve; }); } gets++; return ok({state: 'accepted'}); });
 assert.match(f.el('import-source').children[0].textContent,/代理甲.*定稿第2版.*approved/);
 const pending = f.el('import-form').emit('submit'); await flush();
 assert.equal(f.el('import-source').disabled, true);
 await f.el('import-form').emit('submit'); assert.equal(posts, 1);
 finish(ok({job_id: 'one'})); await pending;
 await f.el('import-refresh').emit('click'); assert.equal(gets, 1); assert.equal(posts, 1);
 assert.match(f.el('import-job-state').textContent, /导入完成/);
 const reader = await fixture(() => { throw Error('unexpected write'); }, false);
 assert.equal(reader.el('import-submit').hidden, true); await reader.el('import-form').emit('submit');
 const commands = [];
 const lost = await fixture(async (url, opt) => { commands.push([opt.headers['Idempotency-Key'], opt.body]); throw Error('lost'); });
 await lost.el('import-form').emit('submit'); lost.el('import-reason').value = 'changed';
 await lost.el('import-form').emit('submit'); assert.deepEqual(commands[0], commands[1]);
 let late;
 const exit = await fixture(async () => new Promise(resolve => { late = resolve; }));
 const writing = exit.el('import-form').emit('submit'); await flush(); exit.events.pagehide(); late(ok({job_id: 'late'})); await writing;
 assert.equal(exit.el('import-job').hidden, true); assert.equal(exit.el('import-source').children.length, 0);
 console.log(JSON.stringify({ok: true, scenarios: ['write interlock', 'status GET never imports', 'readonly hidden', 'uncertain retry same command', 'leave clears and ignores late success']}));
})().catch(e => { console.error(e); process.exitCode = 1; });
