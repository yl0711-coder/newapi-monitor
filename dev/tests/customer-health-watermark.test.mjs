import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import {readFileSync} from 'node:fs';

function healthView() {
  const elements=new Map(), replies=[];
  const element=id=>{
    if(!elements.has(id)) elements.set(id,{textContent:'',innerHTML:'',hidden:false,addEventListener(){}});
    return elements.get(id);
  };
  const window={};
  const context=vm.createContext({window,document:{getElementById:element,hidden:false,addEventListener(){}},
    AbortController,setTimeout(){return 1},clearTimeout(){},
    async fetch(){assert.ok(replies.length,'unexpected fetch');return {ok:true,json:async()=>replies.shift()}}});
  const source=readFileSync(new URL('../../monitor/customer_health.js',import.meta.url),'utf8');
  const end=source.lastIndexOf('})();');
  vm.runInContext(source.slice(0,end)+'\nglobalThis.healthTest={render,ch,load,toggleMonthly,saveCompany,addCustomer};\n'+source.slice(end),context);
  const {render,ch,load}=context.healthTest;
  return {...context.healthTest,element,ch,window,replies,load,render(report){ch.report=report;render()}};
}

const through=Date.UTC(2026,9,8,7,56)/1000;
function report({ready=false,available=true,state='syncing',note='截至 15:56（CST），尾部同步中',total=10}={}) {
  return {day:'2026-10-08',time_zone:'Asia/Shanghai',generated_at:through+160,
    from_ts:Date.UTC(2026,9,7,16)/1000,to_ts:through,
    collection:{ready,metrics_available:available,coverage_complete:available,state,note,through_ts:through,target_ts:through+60},
    rows:[{group_id:1,company:'连续公司',members:[],metrics_ready:available,metrics_state:state,metrics_note:note,
      total,success:9,anomaly:0,failed:1,stability_anomaly:0,stability_failed:1,stability_pct:90,
      primary_models:[{name:'known-model',requests:total,share_pct:100}],fault:'unknown',fault_confidence:'none',
      reason:'已知错误责任待判',channel_scope:'unknown',scope_note:'证据不足',today_spend_usd:null,spend_state:'unavailable'}]};
}

test('certified prefix stays visible while target advances, on refresh and on reentry',async()=>{
  const view=healthView();
  view.replies.push(report({ready:true}));
  await view.load();
  const original=view.element('chRows').innerHTML;
  assert.match(original,/>10</);
  assert.match(original,/known-model/);
  assert.match(original,/90\.0%/);

  view.replies.push(report({ready:false}));
  await view.load();
  assert.equal(view.element('chRows').innerHTML,original,'one-minute target advance must not clear usable metrics');
  assert.match(view.element('chMeta').textContent,/截至 15:56.*尾部同步中/);

  view.ch.inited=true;
  view.window.customerHealthDeactivate();
  view.replies.push(report({ready:false}));
  view.window.customerHealthActivate();
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(view.element('chRows').innerHTML,original,'reentry must render the server-proven prefix again');
  assert.doesNotMatch(view.element('chRows').innerHTML,/回算中|指标未完成/);

  view.replies.push(report({ready:true,total:11,note:'截至 15:57（CST），尾部同步中（已追平定稿目标）'}));
  await view.load();
  assert.match(view.element('chRows').innerHTML,/>11</);
  assert.match(view.element('chMeta').textContent,/截至 15:57/);
});

for(const [state,label] of [['initial_backfill','首次回算中'],['coverage_gap','覆盖有缺口'],
  ['policy_backfill','统计口径更新中'],['source_unavailable','数据来源不可用']]) {
  test(`unavailable ${state} shows its real reason, never stale metrics or false zero`,()=>{
    const view=healthView();
    view.ch.expanded.add(1);
    view.render(report({available:false,state,note:`${label}，<不可用>`}));
    const html=view.element('chRows').innerHTML;
    assert.match(html,new RegExp(label));
    assert.match(html,/&lt;不可用&gt;/);
    assert.doesNotMatch(html,/known-model|90\.0%|<b>10<|<b>0<|lc-fault-tag/);
    assert.doesNotMatch(html,/<不可用>/);
  });
}

test('source failure with a usable local prefix is visibly different from normal synchronization',()=>{
  const view=healthView();
  view.render(report({state:'source_failed',note:'采集失败；截至 15:56（CST），仅展示已确认数据，不代表实时完整数据'}));
  assert.match(view.element('chRows').innerHTML,/>10</);
  assert.match(view.element('chMeta').textContent,/采集失败.*截至 15:56.*不代表实时完整数据/);
  assert.doesNotMatch(view.element('chMeta').textContent,/尾部同步中/);
});

test('zero is shown only for a certified visible interval and labelled as that interval',()=>{
  const view=healthView(), data=report({total:0});
  data.rows[0].success=0;
  data.rows[0].failed=0;
  data.rows[0].stability_pct=null;
  view.render(data);
  assert.match(view.element('chRows').innerHTML,/>0</);
  assert.match(view.element('chRows').innerHTML,/统计窗口内无记录/);
});

test('missing or midnight-only watermark never becomes epoch lag or a query watermark',()=>{
  for(const watermark of [0,Date.UTC(2026,9,7,16)/1000]) {
    const view=healthView(), data=report({available:false,state:'initial_backfill'});
    data.to_ts=data.from_ts;
    data.collection.through_ts=watermark;
    // Also tolerate an old server's invalid lag while a rolling update runs.
    data.collection.lag_seconds=through;
    view.render(data);
    assert.match(view.element('chMeta').textContent,/查询水位 尚未采集／未知/);
    assert.doesNotMatch(view.element('chMeta').textContent,/延迟 \d+ 分钟|查询水位 .*00:00:00/);
  }
});

test('valid watermark retains normal delay display after collection resumes',()=>{
  const view=healthView(), data=report();
  data.collection.lag_seconds=125;
  view.render(data);
  assert.match(view.element('chMeta').textContent,/查询水位 .*15:56:00.*延迟 3 分钟/);
  data.collection.lag_seconds=0;
  view.render(data);
  assert.doesNotMatch(view.element('chMeta').textContent,/延迟|尚未采集／未知/);
});

test('company balance, verified subtotal and member agree at both half-cent boundaries',()=>{
  const view=healthView(), data=report(), row=data.rows[0];
  view.ch.expanded.add(row.group_id);
  for(const [quota,expected] of [[502500,'$1.01'],[-502500,'$-1.01']]){
    const usd=quota/500000;
    row.members=[{user_id:11,balance:{state:'current',quota,usd,captured_at:through}}];
    row.company_balance={state:'low',members:1,verified_members:1,verified_usd:usd};
    view.render(data);
    const full=view.element('chRows').innerHTML;
    assert.equal(full.match(/<td class="ch-company-balance[^"]*"[^>]*><b>([^<]+)<\/b>/)?.[1],expected);
    assert.ok(full.includes('可用余额 <b>'+expected+'</b>'));

    row.members.push({user_id:12,balance:{state:'missing'}});
    row.company_balance={...row.company_balance,state:'partial',members:2};
    view.render(data);
    const partial=view.element('chRows').innerHTML;
    assert.ok(partial.includes('已核实小计 <b>'+expected+'</b>'));
    assert.ok(partial.includes('可用余额 <b>'+expected+'</b>'));
    assert.ok(partial.includes('余额未核全（已核实 1/2）'));
  }
});

test('offline snapshot shows the actual reporting day and separate amount cutoff',async()=>{
  const view=healthView(), data=report();
  data.generated_at=through+2*86400;
  data.collection.mode='local_snapshot';
  data.collection.lag_seconds=2*86400;
  data.rows[0].today_spend_usd=1;
  data.rows[0].spend_state='sampled';
  data.rows[0].spend_through_ts=through-60;
  data.rows[0].channel_scope='no_problem';
  view.ch.expanded.add(1);
  view.replies.push(data,data);
  await view.load();await view.load();
  assert.match(view.element('chMeta').textContent,/统计日 2026-10-08.*快照截止 .*15:56:00/);
  assert.doesNotMatch(view.element('chMeta').textContent,/延迟|正在采集/);
  assert.match(view.element('chRows').innerHTML,/\$1\.00.*截至 .*15:55:00/s);
  assert.match(view.element('chRows').innerHTML,/统计窗口内无问题/);
  assert.doesNotMatch(view.element('chRows').innerHTML,/今日日志记录|今日消耗|今天无问题/);
  assert.equal(view.element('chSpendHeading').textContent,'消耗');

  const missing=report({available:false,state:'coverage_gap',note:'快照没有连续覆盖证明'});
  missing.day='';missing.collection.mode='local_snapshot';missing.collection.through_ts=0;
  view.render(missing);
  assert.match(view.element('chMeta').textContent,/统计日 未知.*快照没有连续覆盖证明/);
  assert.doesNotMatch(view.element('chMeta').textContent,/正在采集/);
  assert.doesNotMatch(view.element('chRows').innerHTML,/\$1\.00|\$0\.00/);
});

test('balance explanations stay with the company without a chart or a complete balance',()=>{
  const view=healthView(), data=report(), row=data.rows[0];
  row.company_balance={state:'low',today_comparison:'below',verified_usd:1234567890.25,earliest_balance_ts:through};
  row.spend_through_ts=through-60;
  function cells(){
    view.render(data);
    const html=view.element('chRows').innerHTML;
    return [html.match(/<td class="ch-company">.*?<\/td>/s)[0],html.match(/<td class="ch-company-balance.*?<\/td>/s)[0]];
  }
  let [company,amount]=cells();
  assert.match(company,/ch-balance-notes.*余额不足典型全天消耗的 50%.*典型全天消耗待核实.*余额最早核实.*已用截至.*余额低于今日已用/s);
  assert.match(amount,/ch-balance-low.*<b>\$1,234,567,890.25<\/b>/);
  assert.doesNotMatch(amount,/余额最早核实|已用截至|余额低于今日已用/);
  row.company_balance={...row.company_balance,state:'partial',members:3,verified_members:2};
  [company,amount]=cells();
  assert.match(company,/余额未核全（已核实 2\/3）.*今日比较不可判断/s);
  assert.doesNotMatch(company,/余额低于今日已用/);
  assert.doesNotMatch(amount,/ch-balance-low/);
  row.monthly_card=true;
  [company,amount]=cells();
  assert.doesNotMatch(company,/ch-balance-notes|余额低于今日已用/);
  assert.match(amount,/>月卡用户<\/td>/);
});

test('half-day display uses the exact server decision independently of rounded amounts',()=>{
  const v=healthView(),data=report();
  for(const [usd,state] of [[120,'sufficient'],[80,'sufficient'],[50,'sufficient'],[49.999,'low'],[49.99,'low'],[0,'low'],[-1,'low'],[0,'daily_spend_unknown']]){
    data.rows[0].company_balance={state,verified_usd:usd};
    v.render(data);
    const html=v.element('chRows').innerHTML;
    assert.equal(html.includes('ch-balance-low'),state==='low');
    assert.equal(html.includes('余额不足典型全天消耗的 50%'),state==='low');
    assert.equal(html.includes('日耗待判断'),state==='daily_spend_unknown');
  }
});

test('monthly switch is independent of creation and rename, and recovers from a rejected save',async()=>{
  const v=healthView(),data=report(),calls=[];
  const snapshot=monthly_card=>({...data,rows:[{...data.rows[0],monthly_card,company_balance:{state:'low',verified_usd:0}}]});
  v.ch.expanded.add(1);
  v.render(snapshot(false));
  const html=()=>v.element('chRows').innerHTML;
  assert.match(html(),/role="switch".*aria-checked="false"/s);
  assert.doesNotMatch(html(),/chEditMonthly/);
  let fail=true;
  v.window.usageMutationPost=async(path,body,key)=>{
    calls.push([path,JSON.parse(JSON.stringify(body)),key]);
    return {res:{ok:!fail},data:fail?{error:'保存被拒绝'}:{ok:true}};
  };
  await v.toggleMonthly(1);
  assert.match(html(),/aria-checked="false".*role="alert">保存被拒绝/s);
  fail=false;v.replies.push(snapshot(true));
  await Promise.all([v.toggleMonthly(1),v.toggleMonthly(1)]);
  assert.equal(calls.length,2);
  assert.deepEqual(calls[1][1],{id:1,monthly_card:true});
  assert.equal(calls[1][2],calls[0][2]);
  assert.match(html(),/aria-checked="true"/);
  assert.doesNotMatch(html(),/ch-balance-low/);
  v.element('chEditName-1').value='改名';v.replies.push(snapshot(true));
  await v.saveCompany(1);
  assert.deepEqual(calls.at(-1)[1],{id:1,name:'改名'});
  v.replies.push(snapshot(false));await v.toggleMonthly(1);
  assert.deepEqual(calls.at(-1)[1],{id:1,monthly_card:false});
  assert.match(html(),/ch-balance-low/);
  v.element('chUsername').value='17';v.element('chCompany').value='新增';
  v.replies.push(snapshot(false));await v.addCustomer();
  assert.deepEqual(calls.at(-1)[1],{input:'17',company:'新增'});
});
