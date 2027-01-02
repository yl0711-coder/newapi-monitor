import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';

const script=readFileSync(new URL('../../monitor/portal_export_center.js',import.meta.url),'utf8');
const ready=(id,title)=>({id,title,state:'ready',bytes:2048,rows:1,done:1,total:1,created_at:1,expires_at:4e9,keep_days:7});
const settle=()=>new Promise(resolve=>setImmediate(resolve));

// The script with a page just large enough to open and leave the export center.
function center(request){
  const nodes=new Map();
  const node=()=>({dataset:{},style:{},textContent:'',innerHTML:'',title:'',appendChild(){},after(){},setAttribute(){},addEventListener(){},
    querySelector(q){return q==='[data-wait]'&&this.innerHTML.includes('data-wait')?{}:null;},querySelectorAll(){return [];}});
  const $=id=>{if(!nodes.has(id))nodes.set(id,node());return nodes.get(id);};
  const document={createElement:node,getElementById:$,head:node(),body:node(),querySelector:node,querySelectorAll:()=>[node()]};
  const ctx=vm.createContext({document,$,window:{},location:{},esc:String,view:'logs',URLSearchParams,
    setTimeout:()=>0,clearTimeout(){},syncDomainFilters(){},fetch:request});
  ctx.showView=v=>{ctx.view=v;};
  vm.runInContext(script,ctx);
  return {show:v=>ctx.showView(v),rows:()=>$('xcRows').innerHTML,message:()=>$('xcMsg').textContent};
}
const answer=tasks=>({ok:true,status:200,json:async()=>({ok:true,tasks})});

test('opening the export center never offers the list of the last visit',async()=>{
  const waiting=[];
  const c=center(()=>new Promise(resolve=>waiting.push(resolve)));
  c.show('exports');
  waiting.shift()(answer([ready('old','first export')]));await settle();
  assert.match(c.rows(),/data-get="old"/);
  c.show('logs');c.show('exports');
  assert.doesNotMatch(c.rows(),/data-get/);
  assert.match(c.rows(),/加载中/);
  waiting.shift()(answer([ready('new','second export'),ready('old','first export')]));await settle();
  assert.match(c.rows(),/data-get="new"[^]*data-get="old"/);
  assert.doesNotMatch(c.rows(),/加载中/);
});
test('a failed first load says so instead of loading forever',async()=>{
  const c=center(async()=>({ok:false,status:503,json:async()=>({error:'busy'})}));
  c.show('exports');await settle();
  assert.equal(c.message(),'busy');
  assert.equal(c.rows(),'');
});
