import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import {readFileSync} from 'node:fs';
const read=n=>readFileSync(new URL('../../monitor/'+n,import.meta.url),'utf8');
const u=(requests,cost_usd)=>({requests,tokens:requests*10,cost_usd});
const hk=(id,status,usage,groups=[{name:'hkg',usage}])=>({id,name:'hk-'+id,host:'api.x.example',status,current:true,usage,groups});
const main=(name,extra={})=>({key:'domain:'+name,domain:name,configured:true,usage:u(2,4),upstream:{configured:true,balance_usd:7},
  vendors:[{name:'v',channels:[{id:1,name:'main-1',current:true,status:1,usage:u(2,4),groups:[{name:'mg',usage:u(2,4)}],configured_groups:['mg']}]}],...extra});
function setup(domains,hkState={available:true,usage:u(8,3)}){
  const els=new Map(),el=id=>{if(!els.has(id))els.set(id,{innerHTML:'',querySelector(){return null},removeAttribute(){}});return els.get(id)};
  const context=vm.createContext({window:{},document:{addEventListener(){},getElementById:el}});
  vm.runInContext(read('channel_data_status.js'),context);
  const code=read('channel_management.js'),end=code.lastIndexOf('})();');
  vm.runInContext(code.slice(0,end)+'\nglobalThis.api={cm,render};\n'+code.slice(end),context);
  const {cm,render}=context.api;
  cm.report={domains,meta:{data_coverage:{complete:true}},finance:{can_edit:true},summary:{usage:u(2,4)}};
  if(hkState)cm.report.hk=hkState;
  return{cm,draw(site=''){cm.filters.site=site;for(const d of domains)cm.expandedDomains.add(d.key);render();return{body:el('cmBody').innerHTML,sum:el('cmSummary').innerHTML}}};
}
const card=(html,key)=>html.split('data-cm-card="').find(x=>x.startsWith(key+'"'))||'';
test('a shared upstream shows one balance and keeps the two usages apart',()=>{
  const {draw}=setup([main('shared.example',{hk_channels:[hk(1,1,u(5,2)),hk(2,2,u(3,1))]})]);
  const {body,sum}=draw(),c=card(body,'domain:shared.example');
  assert.equal(c.match(/上游当前余额/g).length,1);assert.match(c,/<b>\$7\.00<\/b><em[^>]*>两站共用<\/em>/);
  assert.match(c,/<b>\$4\.00<\/b><em[^>]*>香港站另计 \$3\.00<\/em>/);assert.match(c,/两站共用，含香港站消耗/);
  assert.match(sum,/上游当前余额汇总<\/small><b>\$7\.00/);assert.match(sum,/<b>\$4\.00<\/b><span>主站 · 香港站另计 \$3\.00/);
  assert.match(c,/main-1/);assert.match(c,/hk-1/);assert.match(c,/主站<\/span>mg<\/b>/);assert.match(c,/香港站<\/span>hkg<\/b>/);assert.match(c,/停用/);assert.doesNotMatch(c,/\$7\.00<\/b><\/span><span[^>]*><small>用户侧/);
});
test('the site filter narrows usage but never hides a recharge warning',()=>{
  const low={configured:true,balance_usd:1,assessment:{available:true,status:'critical',estimated_runway_days:0}};
  const {draw}=setup([main('low.example',{upstream:low}),main('shared.example',{hk_channels:[hk(1,1,u(5,2))]})]);
  let v=draw('hk');
  assert.match(v.sum,/当前实际渠道<\/small><b>1<\/b><span>仅香港站 · 1 启用 · 0 停用/);
  assert.equal(card(v.body,'domain:low.example'),'');assert.match(v.sum,/余额已用尽/);assert.doesNotMatch(v.body,/main-1/);
  assert.match(card(v.body,'domain:shared.example'),/<b>\$2\.00<\/b><em[^>]*>香港站<\/em>/);assert.match(v.sum,/仅香港站/);
  assert.match(card(v.body,'domain:shared.example'),/两站共用/);
  v=draw('main');assert.doesNotMatch(v.body,/hk-1/);assert.match(v.sum,/仅主站/);
});
test('an upstream without an account says so instead of showing zero',()=>{
  const {draw}=setup([{key:'hk:x.example',domain:'x.example',hk_only:true,usage:u(0,0),upstream:{configured:false},vendors:[],hk_channels:[hk(1,1,u(5,2)),hk(3,3,u(0,0),[])]}]);
  const {body,sum}=draw(),c=card(body,'hk:x.example');
  assert.match(c,/余额未接入/);assert.match(sum,/余额未接入/);assert.match(sum,/香港站 1 个渠道自动禁用/);
  assert.doesNotMatch(c,/上游当前余额|倍率待配置|账户配置/);assert.match(c,/本期没有用量的渠道/);assert.match(c,/100\.0%/);
});
test('unknown status is neither enabled nor disabled, and problems are announced',()=>{
  const {cm,draw}=setup([{key:'hk:unmatched',domain:'香港站未识别上游',hk_only:true,usage:u(0,0),upstream:{},vendors:[],hk_channels:[hk(1,-1,u(5,2))]}],{available:true,usage:u(5,2),message:'尚未<同步>'});
  assert.match(draw().body,/状态未同步/);assert.match(draw().body,/尚未&lt;同步&gt;/);assert.doesNotMatch(draw().sum,/余额未接入/);
  for(const s of ['enabled','disabled']){cm.filters.status=s;assert.doesNotMatch(draw().body,/hk-1/)}
});
test('without Hong Kong data the page reads exactly as before',()=>{
  const {draw}=setup([main('a.example')],null),{body,sum}=draw();
  assert.doesNotMatch(body+sum,/香港|两站|site-tag/);assert.match(body,/全站用户侧消费/);
});
test('an unreadable Hong Kong store is not shown as zero',()=>{
  const {sum,body}=setup([main('a.example')],{available:false,usage:u(0,0),message:'香港站渠道数据暂时无法读取'}).draw();
  assert.match(sum,/香港站另计 —/);assert.match(body,/暂时无法读取/);assert.match(body,/main-1/);
});
