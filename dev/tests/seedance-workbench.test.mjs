import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
const read=n=>fs.readFileSync(new URL('../../monitor/'+n,import.meta.url),'utf8');
test('Seedance paste extracts only allowed features before submission',()=>{
 const js=read('seedance.js');const start=js.indexOf('function structured(');
 const parse=vm.runInNewContext(js.slice(start,js.indexOf('function showDelivery',start))+'\nclassify');
 assert.equal(parse('AuthenticationError: The API key status is not active; Authorization: private'),'AuthenticationError The API key status is not active');
 assert.equal(parse('unknown <script>'),'');
 assert.equal(parse('queued'),'queued');
 assert.equal(parse('{"status":"queued"}'),'queued');
 for(const s of ['Task not queued','not queued','queued private','unqueued','{"status":"queued","http":429}','{"status":"queued","error":{"code":"RateLimitExceeded"}}','{"status":"queued","error":{"message":"rejected"}}'])assert.equal(parse(s),'');
 assert.equal(parse('queued',429),'');
 assert.equal(parse('queued',200,'RateLimitExceeded'),'');
 assert.doesNotMatch(js,/localStorage|sessionStorage|indexedDB|https?:/);
});
test('Workbench refresh coalesces, a hidden tab cannot publish a late response',async()=>{
 const pane={hidden:false},events={};let release,calls=0,applied=0;
 const document={hidden:false,getElementById:()=>pane,addEventListener:(k,f)=>{events[k]=f}};
 const window={addEventListener:document.addEventListener};
 vm.runInNewContext(read('workbench.js'),{window,document,clearTimeout,setTimeout});
 window.MonitorWB.register('seedance',async({current})=>{
  calls++;await new Promise(resolve=>{release=resolve});if(current())applied++
 });
 window.monitorWorkbenchTab('seedance');
 events.focus();events.visibilitychange();assert.equal(calls,1);
 window.monitorWorkbenchTab('alerts');release();await new Promise(resolve=>setImmediate(resolve));
 assert.equal(applied,0);assert.equal(calls,1);
});
