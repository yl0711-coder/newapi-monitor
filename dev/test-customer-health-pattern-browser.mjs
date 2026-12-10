// Replay authenticated handler bodies produced by TestCustomerHealthMoneyPatternSourceReport.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import {createServer} from 'node:http';
import {once} from 'node:events';
import {browserSession} from './browser-session.mjs';
import {balanceCases,checkCompanyBalances} from './customer-health-company-balance-checks.mjs';

const [evidence,scratch,browser,mode,balanceDirectory]=process.argv.slice(2);
assert.ok(evidence&&scratch&&browser,'expected handler evidence directory, browser scratch and Chrome executable');
if(mode)assert.ok(mode==='--balance-reports'&&balanceDirectory,'expected --balance-reports DIR');
const asset=name=>fs.readFileSync(new URL('../monitor/'+name,import.meta.url),'utf8');
const page=asset('page.html');
const tab=page.slice(page.indexOf('<div class="tabpane logchain-page" id="tab-customer-health"'),
  page.indexOf('<div class="tabpane logchain-page" id="tab-alerts"')).replace('id="tab-customer-health" hidden','id="tab-customer-health"');
const html='<!doctype html><meta charset="utf-8"><link rel="stylesheet" href="/theme_tokens.css"><link rel="stylesheet" href="/theme.css">'+
  page.match(/<style>[\s\S]*?<\/style>/)[0]+tab+
  '<script src="/view_refresh.js"></script><script src="/customer_health.js"></script><script>'+
  'const firstReport=new MutationObserver(()=>{if(!document.querySelector(".ch-pattern-summary"))return;chRows.getBoundingClientRect();window.firstPaintedReport=performance.now();firstReport.disconnect()});'+
  'firstReport.observe(chRows,{childList:true});customerHealthActivate()</script>';
const reports=mode
  ?Object.fromEntries(balanceCases.map(state=>[state,JSON.parse(fs.readFileSync(path.join(balanceDirectory,'balance-'+state+'.json')))]))
  :Object.fromEntries(['growth','low','corrected'].map(state=>[state,JSON.parse(fs.readFileSync(path.join(evidence,state+'.json')))]));
// Verify the published medians and ranges from the visible daily net figures.
function reconcile(company){
  const p=company.spend_pattern;
  const ledgers={weekday:{full:[],same_time:[]},weekend:{full:[],same_time:[]}};
  assert.equal(p.days.length,14);
  for(const [i,d] of p.days.entries()){
    assert.equal(d.spend_usd-d.refund_usd,d.net_usd);
    if(i===13)continue;
    const weekday=new Date(d.date+'T12:00:00Z').getUTCDay();
    const day=ledgers[weekday%6===0?'weekend':'weekday'];
    if(d.state==='complete')day.full.push(d.net_usd);
    if(d.same_time_net_usd!==null)day.same_time.push(d.same_time_net_usd);
  }
  for(const [dayType,group] of Object.entries(ledgers)){
    for(const [period,values] of Object.entries(group)){
      values.sort((a,b)=>a-b);
      const actual=p[dayType][period];
      assert.equal(actual.n,values.length);
      for(const [field,q] of [['median_usd',.5],['p25_usd',.25],['p75_usd',.75]]){
        const x=(values.length-1)*q,lo=Math.floor(x),hi=Math.ceil(x);
        assert.equal(actual[field],values[lo]+(x-lo)*(values[hi]-values[lo]));
      }
    }
  }
  return {company:company.company,sorted_daily_values:ledgers,weekday:p.weekday,weekend:p.weekend};
}
let state=mode?balanceCases[0]:'growth';
const assets=new Set(['theme_tokens.css','theme.css','view_refresh.js','customer_health.js']);
const server=createServer((req,res)=>{
  const url=new URL(req.url,'http://127.0.0.1'),file=url.pathname.slice(1);
  res.setHeader('Cache-Control','no-store');
  if(file==='customer-health/report'){res.setHeader('Content-Type','application/json');res.end(JSON.stringify(reports[state]));return}
  if(!file){res.setHeader('Content-Type','text/html;charset=utf-8');res.end(html);return}
  if(assets.has(file)){res.setHeader('Content-Type',file.endsWith('.css')?'text/css':'text/javascript');res.end(asset(file));return}
  res.writeHead(404);res.end();
});
server.listen(0,'127.0.0.1');await once(server,'listening');
const origin='http://127.0.0.1:'+server.address().port;
async function checkPatterns(b){
  const reconciled=reports.growth.rows.map(reconcile);
  const records=[];
  await b.call('Page.navigate',{url:origin+'/'});
  await b.waitFor("document.querySelectorAll('.ch-pattern-summary').length===2");
  for(const name of Object.keys(reports)){
    state=name;
    const company=reports[name].rows.find(r=>r.company==='Alpha');
    const id=company.group_id,selector='[data-ch-row="'+id+'"]';
    await b.click('#chRefresh');
    const row='document.querySelector('+JSON.stringify(selector)+')';
    await b.waitFor(row+'.innerText.includes('+JSON.stringify(company.spend_pattern.summary)+')');
    const low=await b.evaluate("document.querySelectorAll('[data-ch-low]').length");
    assert.equal(low,Number(name==='low'));
    if(name==='low')await b.click('[data-ch-low]');
    else if(!await b.evaluate("!!document.querySelector('.ch-pattern')"))await b.click(selector+' .ch-company-toggle');
    await b.waitFor("!!document.querySelector('.ch-pattern table')");
    const result=await b.evaluate(`({summary:${row}.innerText, actual:document.querySelector('.ch-pattern p b').innerText,
      balances:[...document.querySelectorAll('.ch-balance')].map(e=>e.innerText),days:document.querySelector('.ch-pattern-grid>div:last-child tbody').rows.length,
      redRow:${row}.classList.contains('lc-err'),expanded:${row}.querySelector('button').getAttribute('aria-expanded')})`);
    assert.equal(result.days,14);assert.equal(result.expanded,'true');assert.equal(result.redRow,false);
    assert.ok(result.balances.some(v=>v.includes('$0.00')&&v.includes('最后核实')));
    assert.ok(result.actual.includes('$70.00'));
    records.push({name,low,...result});
    await b.evaluate('window.scrollTo(0,0)');
    await b.screenshot(path.join(evidence,'customer-'+name+'.png'));
  }
  const timings={first_load:[],refresh:[],first_expand:[],repeat_expand:[]};
  for(let i=0;i<12;i++){
    // Measure in Chrome's clock. Navigation-to-render includes loading the
    // local assets and fetching the captured handler body. An expansion is local.
    await b.call('Page.navigate',{url:origin+'/?trial='+i});
    await b.waitFor("document.querySelectorAll('.ch-pattern-summary').length===2");
    const trial=await b.evaluate(`(async()=>{
      const box=document.getElementById('chRows'),button=()=>box.querySelector('.ch-company-toggle');
      const first=performance.getEntriesByName(location.origin+'/customer-health/report').at(-1);
      const first_load=window.firstPaintedReport;
      const start=performance.now();
      const result=new Promise(resolve=>{
        const observer=new MutationObserver(()=>{
          if(performance.getEntriesByName(first.name).length<2)return;
          box.getBoundingClientRect();observer.disconnect();resolve(performance.now()-start);
        });
        observer.observe(box,{childList:true});
      });
      document.getElementById('chRefresh').click();
      const refresh=await result;
      function expand(){
        const begin=performance.now();button().click();
        document.querySelector('.ch-pattern').getBoundingClientRect();
        return performance.now()-begin;
      }
      const first_expand=expand();button().click();
      return {first_load,refresh,first_expand,repeat_expand:expand()};
    })()`);
    for(const key of Object.keys(timings)){assert.ok(Number.isFinite(trial[key]));timings[key].push(trial[key])}
  }
  await b.call('Emulation.setDeviceMetricsOverride',{width:390,height:844,deviceScaleFactor:1,mobile:false});
  assert.ok(await b.evaluate("document.querySelector('.ch-pattern-grid>div').clientWidth>0"));
  const sparsePath=path.join(evidence,'sparse.json');
  if(fs.existsSync(sparsePath)){
    reports.sparse=JSON.parse(fs.readFileSync(sparsePath,'utf8'));
    state='sparse';
    const company=reports.sparse.rows.find(row=>row.company==='Beta');
    const row='[data-ch-row="'+company.group_id+'"]';
    const readSummary="document.querySelector("+JSON.stringify(row+' .ch-pattern-summary')+").innerText";
    await b.click('#chRefresh');
    await b.waitFor(readSummary+".includes('可比日期不足')");
    const summary=await b.evaluate(readSummary);
    assert.match(summary,/昨天全天 1409\.00 美元/);
    assert.match(summary,/昨天截至 12:00 实测 1059\.00 美元/);
    assert.doesNotMatch(summary,/通常|典型/);
    await b.click(row+' .ch-company-toggle');
    const table='#chPattern-'+company.group_id+' .ch-pattern-grid table';
    await b.waitFor("!!document.querySelector("+JSON.stringify(table)+")");
    const stats=await b.evaluate("[...document.querySelector("+JSON.stringify(table)+").tBodies[0].rows].map(r=>[...r.cells].map(c=>c.textContent))");
    assert.deepEqual(stats.slice(0,2),[['工作日 · 全天','1','—','—'],['工作日 · 同期','1','—','—']]);
    records.push({name:'sparse',company:company.company,summary,stats});
  }
  assert.deepEqual(b.exceptions,[]);assert.deepEqual(b.external,[]);
  fs.writeFileSync(path.join(evidence,'customer-browser.json'),JSON.stringify({browser:b.version.product,reconciled,records,
    timings:{definition:'milliseconds to DOM layout; first_load is navigation on a new document with no-store loopback replay, refresh reuses the loaded page; expansions read no network',samples:timings}},null,2));
}
let b;
try{
  b=await browserSession({browser,scratch,origin});
  if(mode){
    const records=await checkCompanyBalances(b,origin,reports,name=>{state=name},name=>b.screenshot(path.join(evidence,'company-balance-'+name+'.png')));
    fs.writeFileSync(path.join(evidence,'company-balance-browser.json'),JSON.stringify({browser:b.version.product,records,external:b.external,exceptions:b.exceptions},null,2));
  }else await checkPatterns(b);
}finally{try{if(b)await b.close()}finally{server.close()}}
