import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
const source=readFileSync(new URL('../../monitor/hk_usage.js',import.meta.url),'utf8');
function fixture(hash,saved){
  const store=new Map(saved?[['monitor:site',saved]]:[]),nav=[],location={pathname:'/',search:'',hash};
  const btn=site=>({dataset:{site},attrs:{},setAttribute(k,v){this.attrs[k]=v}}),btns=[btn('main'),btn('hk')],nodes={},opened=[];let click,moved;
  const el=id=>nodes[id]??={hidden:false,innerHTML:'',textContent:'',addEventListener(t,f){if(id==='siteSwitch')click=f},querySelectorAll:()=>btns};
  const window={addEventListener(t,f){if(t==='hashchange')moved=f},monitorNavigate:(tab,ctx)=>nav.push({tab,ctx:{...ctx}})};
  vm.runInNewContext(source,{window,switchTab:(tab,keep)=>opened.push([tab,keep]),location,URLSearchParams,document:{getElementById:el},history:{replaceState(a,b,u){location.hash=new URL(u,'http://x').hash}},
    sessionStorage:{getItem:k=>store.get(k)??null,setItem:(k,v)=>store.set(k,v)},AbortController,fetch(){}});
  return{opened,move:h=>{location.hash=h;moved()},site:window.MonitorSite,location,nav,btns,el,store,click:s=>click({target:{closest:()=>btns.find(b=>b.dataset.site===s)}})};
}
test('the chosen site follows the user between pages and survives a refresh',()=>{
  const v=fixture('#tab=usage','hk');v.site.enter('usage');v.site.paint('usage');
  assert.equal(v.site.current(),'hk');assert.match(v.location.hash,/site=hk/);assert.equal(v.btns[1].attrs['aria-pressed'],'true');
  v.location.hash='#tab=usage-logs';v.site.enter('usage-logs');assert.match(v.location.hash,/site=hk/);
});
test('a link without a site that carries filters always means the main site',()=>{
  const v=fixture('#tab=usage-logs&source_epoch=e&log_id=1','hk');v.site.enter('usage-logs');
  assert.equal(v.site.current(),'main');assert.doesNotMatch(v.location.hash,/site=/);assert.match(v.location.hash,/log_id=1/);
});
test('pages without Hong Kong data hide the switch and keep the choice',()=>{
  const v=fixture('#tab=stability','hk');v.site.enter('stability');v.site.paint('stability');
  assert.equal(v.el('siteSwitch').hidden,true);assert.equal(v.location.hash,'#tab=stability');assert.equal(v.store.get('monitor:site'),'hk');
});
test('switching keeps the time range but drops filters that name another site\'s ids',()=>{
  const v=fixture('#tab=usage-logs&startTime=1&endTime=2&channel=11&page=3');v.site.enter('usage-logs');v.click('hk');
  assert.deepEqual(v.nav,[{tab:'usage-logs',ctx:{site:'hk',startTime:'1',endTime:'2'}}]);
  v.click('main');assert.equal(v.nav.length,1);
});
test('an unknown site in the address falls back to the main site',()=>{
  const v=fixture('#tab=usage&site=zz','hk');v.site.enter('usage');assert.equal(v.site.current(),'main');
});
test('going back in the browser reopens the page for the site in the address',()=>{
  const v=fixture('#tab=usage-logs&site=hk');v.site.enter('usage-logs');
  v.move('#tab=usage-logs&startTime=1');assert.deepEqual(v.opened,[['usage-logs',true]]);
  v.move('#tab=stability');assert.equal(v.opened.length,1);
});
