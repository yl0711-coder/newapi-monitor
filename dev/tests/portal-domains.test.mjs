import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';

const html=fs.readFileSync(new URL('../../monitor/portal.html',import.meta.url),'utf8');
const A='nexusapi.link',B='apibridge.link',BOTH=[{name:A},{name:B,types:[1,2,4,5,6]}];
// A member "same" has ID 7 on both domains, and ID 8 is a different person on each.
const DATA={
  [A]:{from:'2026-12-01',to:'2026-12-31',days:['2026-12-31','2026-12-30'],
    users:[{user_id:7,username:'same',email:'s@example.com',total_usd:2,balance_usd:10,total_used_usd:20},{user_id:8,username:'only-a',total_usd:1,balance_usd:1,total_used_usd:1}],
    cells:[{user_id:7,date:'2026-12-31',cost_usd:2},{user_id:8,date:'2026-12-30',cost_usd:1}],
    by_model:[{key:'m1',cost_usd:2,requests:2,tokens:5},{key:'m2',cost_usd:1,requests:1,tokens:1}],
    daily_by_model:[{date:'2026-12-31',model:'m1',cost_usd:2},{date:'2026-12-30',model:'其他',other:true,cost_usd:1}]},
  [B]:{from:'2026-12-01',to:'2026-12-31',days:['2026-12-31','2026-12-30'],
    users:[{user_id:7,username:'same',total_usd:5,balance_usd:30,total_used_usd:6},{user_id:8,username:'only-b',total_usd:4,balance_usd:null,total_used_usd:4}],
    cells:[{user_id:7,date:'2026-12-31',cost_usd:5},{user_id:8,date:'2026-12-31',cost_usd:4}],
    by_model:[{key:'m1',cost_usd:5,requests:3,tokens:7},{key:'m2',cost_usd:4,requests:1,tokens:1}],
    daily_by_model:[{date:'2026-12-31',model:'m1',cost_usd:5},{date:'2026-12-31',model:'m2',cost_usd:4}]},
};
const domainOf=url=>/domain=apibridge/.test(url)?B:A;
function harness(domains,answer=url=>({ok:true,data:DATA[domainOf(url)]})){
  const els={},urls=[],classes=new Set();
  const $=id=>els[id]||(els[id]={hidden:false,textContent:'',innerHTML:'',value:'',style:{},options:[],selectedOptions:[],length:1,addEventListener(){}});
  const ctx=vm.createContext({$,esc:String,fmtCost:v=>'$'+v.toFixed(2),Date,DAILY_STACK_TOP:6,rangeDates:()=>({from:'2026-12-01',to:'2026-12-31'}),
    document:{body:{classList:{add:c=>classes.add(c),remove:c=>classes.delete(c),toggle:(c,on)=>on?classes.add(c):classes.delete(c)}},querySelectorAll:()=>[]},
    api:async url=>{urls.push(url);return answer(url);},hideLogRawTip(){},cboxCommitCustom(){},loadLogs(){},load(){urls.push('load');},backToList(){},cboxSetDisplay(){}});
  vm.runInContext(`let range='7d',view='overview',exporting=false,detailUid=null,detailTok=null,logDirty=false,ov={users:[]},lastLoadedRange={domain:'all'};`,ctx);
  const from=html.indexOf('// 客户用过的域名'),to=html.indexOf('// ---- 两个域名'),end=html.indexOf('// 天数(含两端);');
  vm.runInContext(html.slice(from,html.indexOf('const cstDayStr',from)).replace('/*PORTAL_DOMAINS*/[]',JSON.stringify(domains)),ctx);
  vm.runInContext(html.slice(to,end),ctx);
  vm.runInContext(html.match(/^const domainRows=.*$/m)[0],ctx);
  for(const name of ['knownSum','fmtUsedTotal','fillMemberSelect','renderStat','logContractError','logDomains','logQuery'])vm.runInContext(html.match(new RegExp(`^function ${name}\\([^]*?^}`,'m'))[0],ctx);
  return {ctx,$,urls,classes,run:s=>vm.runInContext(s,ctx),load:async()=>{ctx.r=await vm.runInContext("readOverview('2026-12-01','2026-12-31',{})",ctx);if(ctx.r.ok)vm.runInContext('ov=r.data',ctx);return ctx.r;}};
}
const plain=v=>JSON.parse(JSON.stringify(v));

test('a main-site customer sends the same requests as before',async()=>{
  const h=harness([]);await h.load();
  assert.deepEqual(h.urls,['/api/overview?from=2026-12-01&to=2026-12-31']);
  h.run('renderDomains()');assert.equal(h.classes.has('domain-all'),false);
  h.$('logMember').value='7';assert.equal(h.run('logQuery()'),'from=2026-12-01&to=2026-12-31&member=7');
  h.run('renderStat()');assert.match(h.$('statBar').innerHTML,/当前总余额/);
});

test('both domains open together, matched by name and never by ID',async()=>{
  const h=harness(BOTH),{data}=await h.load();
  assert.equal(h.urls.length,2);assert.equal(data.users.length,3);
  const u=plain(data.users.find(x=>x.username==='same'));
  assert.equal(u.total_usd,7);assert.equal(u.total_used_usd,26);assert.equal(u.email,'s@example.com');
  assert.deepEqual(u.parts.map(p=>[p.domain,p.balance_usd]),[[A,10],[B,30]]);
  assert.equal(data.cells.find(c=>c.user_id===u.user_id).cost_usd,7);
  assert.equal(data.cells.length,3);
});

test('spending is added up, balances stay per domain, and unknown is not zero',async()=>{
  const h=harness(BOTH);await h.load();h.run('renderStat()');
  const out=h.$('statBar').innerHTML;
  assert.match(out,/>\$31\.00</);assert.match(out,/>\$12\.00</);assert.match(out,/>3</);
  assert.match(out,/当前余额 · nexusapi\.link<\/span><span class="sv green">\$11\.00/);
  assert.match(out,/当前余额 · apibridge\.link<\/span><span class="sv green">—/);
  assert.doesNotMatch(out,/当前总余额|\$41\.00/);
});

test('when one domain cannot be read no total is shown',async()=>{
  const h=harness(BOTH,url=>domainOf(url)===B?{ok:false,error:'x'}:{ok:true,data:DATA[A]});
  await h.load();h.run('renderStat()');
  const out=h.$('statBar').innerHTML;
  assert.match(out,/范围消费<\/span><span class="sv"[^>]*>—/);
  assert.match(out,/累计总消耗<\/span><span class="sv amber"[^>]*>—/);
  assert.match(out,/apibridge\.link<\/span><span class="sv green">—/);assert.match(out,/\$11\.00/);
  const none=harness(BOTH,()=>({ok:false}));assert.equal((await none.load()).ok,false);
});

test('the daily trend keeps every amount and names only models known on both sides',async()=>{
  const h=harness(BOTH),{data}=await h.load();
  assert.deepEqual(plain(data.by_model.map(m=>[m.key,m.cost_usd])),[['m1',7]]);
  assert.equal(data.daily_by_model.reduce((s,r)=>s+r.cost_usd,0),12);
  assert.equal(data.daily_by_model.find(r=>r.model==='m1').cost_usd,7);
  assert.deepEqual(plain(data.daily_by_model.filter(r=>r.other).map(r=>[r.date,r.cost_usd])),[['2026-12-30',1],['2026-12-31',4]]);
});

test('a partly loaded domain limits both to the same dates',async()=>{
  const h=harness(BOTH,url=>({ok:true,data:domainOf(url)===A?{...DATA[A],range_partial:true,from:'2026-12-20'}:DATA[B]}));
  await h.load();
  assert.equal(h.urls.length,3);assert.match(h.urls[2],/from=2026-12-20&to=2026-12-31&domain=apibridge/);
});

test('member filters use each domain’s own ID',async()=>{
  const h=harness(BOTH);await h.load();const id=name=>h.run(`ov.users.find(u=>u.username==='${name}').user_id`);
  h.$('logMember').value=id('same');
  assert.match(h.run('logQuery()'),/&member=7&member_hk=7&domain=all$/);
  h.$('logMember').value=id('only-b');
  assert.match(h.run('logQuery()'),/to=2026-12-31&member_hk=8&domain=all$/);
  assert.match(h.run(`logQuery('${B}')`),/&member=8&domain=apibridge\.link$/);
  assert.deepEqual(plain(h.run('logDomains()')),[B]);
});

test('merged log pages lose and repeat nothing',async()=>{
  const at={[A]:Array.from({length:130},(_,i)=>1000-i*3),[B]:Array.from({length:75},(_,i)=>990-i*2)};
  const h=harness(BOTH,url=>{
    const d=domainOf(url),n=+new URL('http://x'+url).searchParams.get('cursor'),rows=at[d].slice(n,n+50).map((t,i)=>({id:n+i,created_at:t}));
    return {ok:true,log_contract:1,rows,row_cursors:rows.map((_,i)=>String(n+i+1)),has_more:n+50<at[d].length};
  });
  const seen=[];let cursor='0',more=true;
  while(more){h.ctx.c=cursor;const d=await h.run('readMergedLogs(c,{})');assert.ok(d.rows.length<=50);seen.push(...plain(d.rows));cursor=d.next_cursor;more=d.has_more;assert.ok(seen.length<=205);}
  assert.equal(seen.length,205);assert.equal(new Set(seen.map(r=>r.domain+r.id)).size,205);
  assert.ok(seen.every((r,i)=>!i||r.created_at<=seen[i-1].created_at));
  const bad=harness(BOTH,url=>domainOf(url)===B?{ok:false,error:'查询失败'}:{ok:true,log_contract:1,rows:[],row_cursors:[]});
  assert.equal((await bad.run("readMergedLogs('0',{})")).ok,false,'a missing domain is not hidden');
});

test('choosing a domain asks only that one, and a failed switch goes back',()=>{
  const h=harness(BOTH);
  h.run(`switchDomain('${B}')`);
  assert.equal(h.run('domainParam()'),'&domain=apibridge.link');assert.equal(h.$('billBtn').style.display,'none');
  h.run('restoreDomain()');assert.equal(h.run('merged()'),true);assert.match(h.$('billBtn').textContent,/nexusapi\.link/);
  h.run("switchDomain('other.example')");assert.equal(h.run('merged()'),true);
});

test('customers never read internal site names',()=>assert.doesNotMatch(html,/主站|香港/));

// A select whose options follow its innerHTML, as in a browser.
function memberSelect(){
  let markup='',value='';
  const el={dataset:{},get innerHTML(){return markup;},set innerHTML(v){markup=v;if(!el.options.some(o=>o.value===value))value='';},
    get options(){return [...markup.matchAll(/<option value="([^"]*)">([^<]*)/g)].map(m=>({value:m[1],textContent:m[2]}));},
    get value(){return value;},set value(v){value=el.options.some(o=>o.value===v)?v:'';},
    get selectedOptions(){return el.options.filter(o=>o.value===value);}};
  return el;
}
async function withSelect(answer){
  const h=harness(BOTH,answer),sel=memberSelect();h.ctx.sel=sel;
  h.run("{const old=$;$=id=>id==='logMember'?sel:old(id);}");
  h.go=async d=>{h.run(`domain='${d}'`);await h.load();h.run('fillMemberSelect()');};
  return Object.assign(h,{sel});
}

test('changing the domain never selects a different person with the same ID',async()=>{
  const h=await withSelect();await h.go(A);
  h.sel.value='8';await h.go(A);assert.equal(h.sel.value,'8');
  await h.go(B);assert.equal(h.sel.value,'');
  await h.go(A);h.sel.value='7';await h.go(B);assert.equal(h.sel.value,'7');
  await h.go('all');assert.equal(h.sel.selectedOptions[0].textContent,'same');
});

test('a member is not shown, listed or exported from one domain while the other is unread',async()=>{
  let down=false;
  const h=await withSelect(url=>down&&domainOf(url)===B?{ok:false,error:'x'}:{ok:true,data:DATA[domainOf(url)]});
  await h.go('all');h.sel.value=h.sel.options.find(o=>o.textContent==='only-b').value;
  down=true;await h.go('all');
  assert.equal(h.sel.selectedOptions[0].textContent,'only-b','must not turn into all members');
  h.urls.length=0;down=false;
  for(const call of ["readMember('u:same','2026-12-01','2026-12-31',{})",'readMergedLogs(0,{})']){
    const r=await h.run(call);assert.equal(r.ok,false);assert.match(r.error,/正在更新/);
  }
  assert.deepEqual(h.urls,[]);
  assert.match(html,/if\(memberUnsure\(\$\('logMember'\)\.value\)\)\{[^}]*expFail\(MEMBER_WAIT\);return;\}/);
  await h.go('all');assert.equal(h.sel.selectedOptions[0].textContent,'only-b');
  assert.equal(h.run('memberUnsure($("logMember").value)'),false);
});

test('one unknown member makes the sum unknown',async()=>{
  const data=structuredClone(DATA);data[B].users[1].total_used_usd=null;
  const h=harness(BOTH,url=>({ok:true,data:data[domainOf(url)]}));await h.load();h.run('renderStat()');
  const out=h.$('statBar').innerHTML;
  assert.match(out,/累计总消耗<\/span><span class="sv amber"[^>]*>—/);
  assert.match(out,/apibridge\.link<\/span><span class="sv green">—/);
  assert.match(out,/nexusapi\.link<\/span><span class="sv green">\$11\.00/);
});
