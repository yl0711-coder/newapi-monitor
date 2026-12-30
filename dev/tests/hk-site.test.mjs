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
test('users are shown by name, escaped, and by number only when no name is known',()=>{
  const start=source.indexOf('const userText='),end=source.indexOf('\nconst companyTag=');
  const name=vm.runInNewContext(`(()=>{const E=v=>String(v).replace(/</g,'&lt;');${source.slice(start,end)};return userName})()`);
  const d={users:{4:'a<b'}};
  assert.equal(name(d,4),'a&lt;b');assert.equal(name(d,6),'用户 #6');assert.equal(name({},6),'用户 #6');
  assert.doesNotMatch(source,/其中缓存读取/); // cache reads can exceed the input of cached requests
});
test('company totals on the Hong Kong page add up to the site total',()=>{
  const start=source.indexOf('function companies(d){'),end=source.indexOf('\nfunction matrix');
  const list=[{user_id:1,group_name:'A'},{user_id:2,group_name:'A'},{user_id:3,group_name:''}];
  const companies=vm.runInNewContext(`(()=>{const member=id=>list.find(u=>u.user_id===id);${source.slice(start,end)};return companies})()`,{list});
  const cell=(user_id,cost_usd)=>({user_id,cost_usd,requests:1,prompt_tokens:2,completion_tokens:3,cache_read_tokens:4});
  const out=companies({cells:[cell(1,1),cell(1,2),cell(2,4),cell(3,8),cell(9,16)]});
  assert.deepEqual(JSON.parse(JSON.stringify(out.map(r=>[r.key,r.cost_usd,r.requests]))),[['未分组',24,2],['A',7,3]]);
});

test('the shared companies appear on the Hong Kong page with Hong Kong figures only',()=>{
  const start=source.indexOf('function groupSpend(){'),end=source.indexOf('\nfunction paintGroups');
  const report={cells:[{user_id:1,cost_usd:3},{user_id:9,cost_usd:4}],summary:{cost_usd:7}};
  const html=vm.runInNewContext(`(()=>{const E=String,fmtCost=n=>'$'+n,usageRowCap=9,listState='ok',user=0,group=null,allGroups=false,list=[{user_id:1,group_id:1}];
    const groupOf=id=>+list.find(u=>u.user_id===id)?.group_id||0;${source.slice(start,end)};return groupCards(report)})()`,{report,usageGroups:[{id:1,name:'甲',members:5},{id:2,name:'乙',members:6}]});
  const card=id=>html.split('data-hk-group="').find(x=>x.startsWith(id+'"'));
  assert.match(card('1'),/甲[^]*1 人（主站另有 5）[^]*\$3/);assert.match(card('2'),/乙[^]*香港站暂无用户（主站另有 6）[^]*\$0/);
  assert.match(card('0'),/未分组[^]*1 人[^]*\$4/);assert.match(card(''),/全部用户[^]*2 人[^]*\$7/);
});
