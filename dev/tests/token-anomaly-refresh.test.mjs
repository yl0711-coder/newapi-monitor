import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';
import {access, at, detectionHealth, health, notifyHealth, report, item} from '../token-anomaly-fixture.mjs';

const source = readFileSync(new URL('../../monitor/token_anomaly.js', import.meta.url), 'utf8');

class Element {
  constructor(id) {
    this.id = id;
    this.value = '';
    this.hidden = false;
    this.disabled = false;
    this.checked = false;
    this.open = false;
    this.innerHTML = '';
    this.textContent = '';
    this.attrs = {};
    this.listeners = new Map();
  }
  addEventListener(name, fn) {this.listeners.set(name, fn)}
  setAttribute(name, value) {this.attrs[name] = value}
  getAttribute(name) {return this.attrs[name] ?? null}
  focus() {this.focused = true}
  showModal() {this.open = true}
  close() {this.open = false}
}

function fixture(start=Date.now()) {
  let clock=start;
  const elements = new Map();
  const element = id => {
    if (!elements.has(id)) elements.set(id, new Element(id));
    return elements.get(id);
  };
  const events = {window: new Map(), document: new Map()};
  const requests = [];
  const timers = new Map();
  let timerID = 0;
  const addEvent = (scope, name, fn) => events[scope].set(name, fn);
  const document = {
    hidden: false,
    activeElement: null,
    getElementById: element,
    querySelector: selector => element('query:' + selector),
    querySelectorAll: () => [],
    addEventListener: (name, fn) => addEvent('document', name, fn),
  };
  const window = {
    scrollX: 0,
    scrollY: 0,
    addEventListener: (name, fn) => addEvent('window', name, fn),
    scrollTo(x,y) {window.scrollX=x;window.scrollY=y},
    monitorNavigationContext: () => ({}),
  };
  const context = vm.createContext({
	Date: class extends Date { static now(){return clock} },
    window,
    document,
    URL,
    URLSearchParams,
    AbortController,
    crypto: {randomUUID: () => 'refresh-test'},
    setTimeout(fn, delay) {
      const id = ++timerID;
      timers.set(id, {fn, delay});
      return id;
    },
    clearTimeout: id => timers.delete(id),
    fetch: (url, options) => new Promise((resolve, reject) => requests.push({url, options, resolve, reject})),
  });
  const end = source.lastIndexOf('})();');
  vm.runInContext(
    source.slice(0, end) + '\nglobalThis.testing={state,load,tokenAnomalyActivate:window.tokenAnomalyActivate,tokenAnomalyDeactivate:window.tokenAnomalyDeactivate};\n' + source.slice(end),
    context,
  );
  const response = (value, status = 200) => ({ok: status === 200, status, json: async () => value});
  const settle = (offset, value = report(), grants = access) => {
    const values = [value, health, detectionHealth, notifyHealth, grants];
    for (const [i, body] of values.entries()) requests[offset + i].resolve(response(body));
  };
  return {
    now: ()=>Math.floor(clock/1000),
	advance: seconds=>{clock+=seconds*1000},
    ...context.testing,
    document,
    window,
    element,
    requests,
    timers,
    events,
    settle,
    async tick(delay) {
      const pending = [...timers.entries()].filter(([, timer]) => timer.delay === delay);
      for (const [id, timer] of pending) {
        timers.delete(id);
        timer.fn();
      }
      await new Promise(setImmediate);
    },
    async emit(scope, name) {
      events[scope].get(name)?.();
      await new Promise(setImmediate);
    },
  };
}

test('today and all results advance in Beijing time, paging pins its date and history stays fixed', async () => {
  const opening=Date.parse('2026-12-08T10:00:10+08:00'),midnight=Date.parse('2026-12-08T00:00:00+08:00')/1000;
  const h=fixture(opening);h.tokenAnomalyActivate();h.settle(0);await new Promise(setImmediate);
  const first=JSON.parse(h.requests[0].options.body);
  assert.equal(first.from,midnight);assert.equal(first.to,opening/1000);assert.equal(first.status,'');assert.equal(first.newest_first,true);
  h.state.query.model='kept-model';h.state.query.model_set=true;
  h.window.scrollY=420;h.advance(65);await h.tick(30000);
  const second=JSON.parse(h.requests[5].options.body);
  assert.equal(second.to-first.to,65);assert.equal(second.from,midnight);
  assert.equal(second.model,'kept-model');h.settle(5);await new Promise(setImmediate);
  assert.equal(h.window.scrollY,420);
  h.advance(45);const paging=h.load(true);h.settle(10);await paging;
  assert.equal(JSON.parse(h.requests[10].options.body).to,second.to);
  h.state.query.timePreset='fixed';
  const fixed={from:h.state.query.from,to:h.state.query.to};h.advance(120);
  const refresh=h.load(false,true);h.settle(15);await refresh;
  const last=JSON.parse(h.requests[15].options.body);
  assert.equal(last.from,fixed.from);assert.equal(last.to,fixed.to);assert.equal(last.newest_first,true);
  h.element('taReset').listeners.get('click')();
  const reset=JSON.parse(h.requests[20].options.body);
  assert.equal(reset.from,midnight);assert.ok(reset.to>fixed.to);assert.equal(reset.model,'');assert.equal(reset.status,'');assert.equal(reset.after_id,undefined);
});

test('midnight clears yesterday and waits for a nonempty interval, with no future second requested', async () => {
  const midnight=Date.parse('2026-12-09T00:00:00+08:00')/1000,h=fixture((midnight-1)*1000);
  h.tokenAnomalyActivate();h.settle(0);await new Promise(setImmediate);
  assert.equal(JSON.parse(h.requests[0].options.body).from,midnight-86400);
  h.advance(1);await h.tick(30000);assert.equal(h.requests.length,5);assert.equal(h.state.items.length,0);
  h.advance(1);await h.tick(1000);
  const first=JSON.parse(h.requests[5].options.body);
  assert.equal(first.from,midnight);assert.equal(first.to,midnight+1);assert.equal(first.after_id,undefined);
  h.settle(5);await new Promise(setImmediate);assert.equal(h.state.loadedPages,1);
});

test('a late response cannot move the end of today behind the last successful refresh', async () => {
  const h=fixture();h.tokenAnomalyActivate();h.settle(0);await new Promise(setImmediate);
  h.advance(31);const old=h.load(false,true);h.advance(31);const newer=h.load(false,true);
  h.settle(10);await newer;const selected={...h.state.query};
  h.settle(5);await old;
  assert.equal(h.state.query.to,selected.to);assert.equal(h.requests[5].options.signal.aborted,true);
});

test('invalid cross-page windows fence both in-flight and automatic requests until corrected',async()=>{
 const h=fixture();h.tokenAnomalyActivate();
 const invalid={token_event:'test-event',token_epoch:'test-epoch',token_from:'1700000000',token_to:'1700864000'};
 h.window.monitorNavigationContext=()=>invalid;h.tokenAnomalyActivate();
 assert.equal(h.requests[0].options.signal.aborted,true);
 h.settle(0);await new Promise(setImmediate);await h.tick(30000);await h.emit('window','focus');
 assert.equal(h.requests.length,5);assert.equal(h.state.report,null);assert.equal(h.element('taError').hidden,false);
 const submit=()=>h.element('taFilters').listeners.get('submit')({preventDefault(){}});
 submit();assert.equal(h.requests.length,5);
 h.element('taToDate').value=h.element('taFromDate').value;h.element('taToTime').value='23:59';h.element('taToTime').listeners.get('input')();
 submit();const corrected=JSON.parse(h.requests[5].options.body);
 assert.equal(corrected.from,1700000000);assert.equal(corrected.source_epoch,'test-epoch');assert.equal(corrected.event_key,'test-event');
 assert.equal(corrected.to-corrected.from,Date.parse(h.element('taToDate').value+'T23:59:00+08:00')/1000-corrected.from);
 h.settle(5,report(corrected));await new Promise(setImmediate);await h.tick(30000);assert.equal(h.requests.length,15);
 h.tokenAnomalyActivate();assert.ok(h.requests[10].options.signal.aborted);
 h.element('taReset').listeners.get('click')();assert.equal(h.requests.length,20);
 const reset=JSON.parse(h.requests[15].options.body);assert.equal(reset.event_key,undefined);assert.equal(reset.status,'');assert.notEqual(reset.source_epoch,'test-epoch');
});

test('Token anomaly auto refresh is local, visible-only, and state-preserving', async () => {
  const h = fixture();
  h.tokenAnomalyActivate();
  h.settle(0);
  await new Promise(setImmediate);
  assert.equal(h.requests.length, 5);
  assert.ok([...h.timers.values()].some(timer => timer.delay === 30000));

  h.state.query.model = 'fixture-model';
  h.state.query.model_set = true;
  h.element('taModel').value = 'fixture-model';
  await h.tick(30000);
  assert.equal(h.requests.length, 10);
  assert.ok(h.requests.slice(5).every(request => request.url.startsWith('/anomalies/token/')));
  h.settle(5);
  await new Promise(setImmediate);
  assert.equal(h.state.query.model, 'fixture-model');
  assert.equal(h.element('taModel').value, 'fixture-model');

  h.document.hidden = true;
  await h.emit('document', 'visibilitychange');
  await h.tick(30000);
  assert.equal(h.requests.length, 10, 'hidden page kept its refresh timer');

  h.document.hidden = false;
  await h.emit('document', 'visibilitychange');
  assert.equal(h.requests.length, 15, 'visible page did not resume its local refresh');
  h.settle(10);
  await new Promise(setImmediate);
  h.tokenAnomalyDeactivate();
  await h.tick(30000);
  assert.equal(h.requests.length, 15, 'deactivated page kept refreshing');
});

test('slow auto refresh keeps the latest focus, scroll and user-closed detail', async () => {
  const h=fixture();h.tokenAnomalyActivate();const initial=report();initial.has_more=false;h.settle(0,initial);await new Promise(setImmediate);
  const range=JSON.stringify(h.state.query);h.element('taDetail').open=true;
  const p=h.load(false,true);
  // Interaction after the request began wins over the old view snapshot.
  h.window.scrollY=480;h.document.activeElement=h.element('taModel');h.element('taDetail').close();
  h.settle(5,initial);await p;
  assert.equal(h.window.scrollY,480);assert.equal(h.element('taModel').focused,true);
  assert.equal(h.element('taDetail').open,false);assert.equal(JSON.stringify(h.state.query),range);
});

test('auto refresh restores a list control by request identity after reordering', async () => {
  const h=fixture();h.tokenAnomalyActivate();const initial=report();initial.has_more=false;h.settle(0,initial);await new Promise(setImmediate);
  const focused=new Element('');focused.attrs['data-ta-detail']='0';h.document.activeElement=focused;
  const p=h.load(false,true),next=report();next.items=[item(9),initial.items[0]];next.has_more=false;
  h.settle(5,next);await p;
  assert.equal(h.element('query:[data-ta-detail="1"]').focused,true);
  assert.equal(h.element('query:[data-ta-detail="0"]').focused,undefined);
});

test('late failed refresh page cannot replace a newer report or failure state', async () => {
  const h=fixture();h.tokenAnomalyActivate();h.settle(0);await new Promise(setImmediate);h.state.loadedPages=2;
  const stale=h.load(false,true);h.settle(5);await new Promise(setImmediate);
  assert.equal(h.requests.length,11);
  const fresh=h.load(false,true),next=report();next.has_more=false;next.items[0].display.customer_name='latest';h.settle(11,next);await fresh;
  assert.equal(h.requests[10].options.signal.aborted,true);h.requests[10].reject(Error('late failed page'));await stale;
  assert.equal(h.state.reportReadFailed,false);assert.match(h.element('taList').innerHTML,/latest/);assert.equal(h.element('taError').hidden,true);
});

test('unavailable local refresh preserves the visible snapshot and shows unknown coverage', async () => {
  const h=fixture();h.tokenAnomalyActivate();const initial=report();initial.has_more=false;h.settle(0,initial);await new Promise(setImmediate);
  const html=h.element('taList').innerHTML,p=h.load(false,true);
  h.settle(5,{...report(),available:false,items:[]});await p;
  assert.equal(h.element('taList').innerHTML,html);assert.match(h.element('taCoverage').textContent,/覆盖未知/);assert.equal(h.element('taError').hidden,false);
});

async function createReceipt(h, ttl=3600,preset='fixed') {
  h.tokenAnomalyActivate();
  h.settle(0);
  await new Promise(setImmediate);
  h.state.query.timePreset=preset;
  h.element('taList').listeners.get('change')({target:{matches:()=>true,dataset:{taSelect:'0'},checked:true}});
  h.element('taTarget').value='supplier-fixture';
  h.element('taTarget').listeners.get('change')();
  h.element('taExportConfirm').checked=true;
  h.element('taExportConfirm').listeners.get('change')();
  const create=h.element('taCreateExport').listeners.get('click')();
  h.requests.at(-1).resolve({ok:true,status:200,json:async()=>({id:'frozen-local',count:1,bytes:128,expires_at:h.now()+ttl,sha256:'f'.repeat(64)})});
  await create;
  assert.equal(h.element('taDownloadExport').disabled,false);
}

test('fixed receipt survives auto refresh, then a supplier grant change withdraws it',async()=>{
  const h=fixture();await createReceipt(h);
  await h.tick(30000);h.settle(6);await new Promise(setImmediate);
  assert.equal(h.state.receipt.id,'frozen-local');assert.equal(h.element('taDownloadExport').disabled,false);
  const refresh=h.load(false,true);
  const changed={...access,export_targets:access.export_targets.map(t=>({...t,channel_ids:[9]}))};
  h.settle(11,report(),changed);await refresh;
  assert.equal(h.state.receipt,null);assert.equal(h.element('taDownloadExport').disabled,true);
  assert.equal(h.element('taExportConfirm').checked,false);
  assert.match(h.element('taExportResult').textContent,/授权已变化/);
});

test('receipt expiry between refreshes blocks download locally, and a denied download withdraws its receipt',async()=>{
  const h=fixture();await createReceipt(h,60);
  h.advance(61);await h.element('taDownloadExport').listeners.get('click')();
  assert.equal(h.requests.length,6);assert.equal(h.state.receipt,null);
  assert.match(h.element('taExportResult').textContent,/到期/);
  const denied=fixture();await createReceipt(denied);
  const download=denied.element('taDownloadExport').listeners.get('click')();
  assert.match(denied.requests.at(-1).url,/exports\/frozen-local\/download$/);
  denied.requests.at(-1).resolve({ok:false,status:403,json:async()=>({error:'供应商授权已撤回'})});
  await download;
  assert.equal(denied.state.receipt,null);assert.equal(denied.element('taDownloadExport').disabled,true);
});

test('refresh invalidates a selected revision when its identity or published hash changes',async()=>{
  for(const field of ['revision','decision_hash']){
    const h=fixture();await createReceipt(h);
    const next=report();next.items[0].request[field]=field==='revision'?3:'b'.repeat(64);
    const refreshed=h.load(false,true);h.settle(6,next);await refreshed;
    assert.equal(h.state.selected.size,0);assert.equal(h.state.receipt,null);assert.equal(h.element('taDownloadExport').disabled,true);
  }
});

test('today keeps the original export range when new requests push the selected revision off its page',async()=>{
  const h=fixture();await createReceipt(h,3600,'today');
  const original=JSON.stringify(h.state.exportRequest.body);
  const id=h.state.exportRequest.body.selection[0].log_id;
  const next=report();next.items=[item(99)];next.current_selection=[String(id)];
  h.advance(31);await h.tick(30000);h.settle(6,next);await new Promise(setImmediate);
  assert.equal(h.state.receipt.id,'frozen-local');assert.equal(h.element('taDownloadExport').disabled,false);
  assert.equal(JSON.stringify(h.state.exportRequest.body),original);
  assert.equal(h.state.query.to,h.state.exportRequest.body.to+31);
  const newer=h.load(false,true);h.settle(11,{...next,current_selection:[]});await newer;
  assert.equal(h.state.receipt,null);assert.equal(h.element('taDownloadExport').disabled,true);
});

test('Beijing midnight starts a fresh list and keeps verifying the issued package in its original interval',async()=>{
  const midnight=Date.parse('2026-12-08T00:00:00+08:00')/1000;
  for(const change of ['revision','grant','expiry']){
    const h=fixture((midnight-10)*1000);
    await createReceipt(h,3600,'today');
    const original=JSON.stringify(h.state.exportRequest.body),body=JSON.parse(original),id=String(body.selection[0].log_id);
    h.advance(31);await h.tick(30000);
    const q=JSON.parse(h.requests[6].options.body);
    assert.equal(q.from,midnight);assert.equal(q.to,midnight+21);
    assert.deepEqual(q.selection_range,{from:body.from,to:midnight-10});assert.deepEqual(q.check_selection,body.selection);
    const next={...report(q),items:[],has_more:false,current_selection:[id]};
    h.settle(6,next);await new Promise(setImmediate);
    assert.equal(h.state.receipt.id,'frozen-local');assert.equal(h.element('taDownloadExport').disabled,false);
    assert.equal(h.state.selected.size,0);assert.equal(h.element('taCreateExport').disabled,true);
    assert.equal(JSON.stringify(h.state.exportRequest.body),original);
    assert.match(h.element('taExportNote').textContent,/已生成包的时段/);
    if(change==='expiry')h.advance(3600);
    const p=h.load(false,true);
    if(change!=='expiry')assert.deepEqual(JSON.parse(h.requests[11].options.body).check_selection,body.selection);
    const grants=change==='grant'?{...access,export_targets:[]}:access;
    h.settle(11,{...next,current_selection:change==='revision'?[]:[id]},grants);await p;
    assert.equal(h.state.receipt,null,change);assert.equal(h.element('taDownloadExport').disabled,true,change);
  }
});

test('slow first report survives timer and focus, stalled health does not hide it',async()=>{
 const h=fixture();h.tokenAnomalyActivate();
 await h.tick(30000);await h.emit('window','focus');await h.emit('document','visibilitychange');
 assert.equal(h.requests.length,5);assert.equal(h.requests[0].options.signal.aborted,false);
 const first=report();h.requests[0].resolve({ok:true,json:async()=>first});
 await new Promise(setImmediate);
 assert.equal(h.state.loadedPages,1);assert.equal(h.element('taList').attrs['aria-busy'],'false');
 assert.match(h.element('taCoverage').textContent,/覆盖未知/);
 h.requests[1].resolve({ok:false,status:503,json:async()=>({})});
 await new Promise(setImmediate);assert.equal(h.state.items.length,first.items.length);
 await h.tick(30000);assert.equal(h.requests.length,10);assert.equal(h.requests[2].options.signal.aborted,true);
 h.settle(5);await new Promise(setImmediate);
 const text=h.element('taCoverage').textContent;
 h.requests[2].reject(new Error('late'));await new Promise(setImmediate);
 assert.equal(h.element('taCoverage').textContent,text);assert.doesNotMatch(text,/健康信息未取得/);
});
