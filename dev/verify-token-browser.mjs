// Validate the real Monitor UI, its authenticated API, and a frozen detail on a loopback fixture.
import assert from 'node:assert/strict';
import {createReadStream, mkdirSync, readFileSync, readdirSync, writeFileSync} from 'node:fs';
import {createHash} from 'node:crypto';
import path from 'node:path';
import {browserSession} from './browser-session.mjs';

const args = process.argv.slice(2);
function option(name, fallback) {
  const index = args.indexOf(name);
  if(index < 0 && fallback !== undefined) return fallback;
  assert.ok(index >= 0 && args[index + 1], name+' is required');
  return args[index + 1];
}
const origin = new URL(option('--origin','http://127.0.0.3:8204')).origin;
assert.ok(/^http:\/\/127\.\d+\.\d+\.\d+:\d+$/.test(origin));
const output = path.resolve(option('--out'));
const isolated = args.includes('--isolated-fixture');
const b = await browserSession({browser:option('--browser'),scratch:option('--scratch'),origin});
async function verifyStatusAndReceipt(at){
  const minute=Math.floor(at/60)*60;
  const beijing=seconds=>new Date((seconds+8*3600)*1000).toISOString().slice(0,16);
  await b.evaluate(`(()=>{
    for (const [prefix, stamp] of [['taFrom', ${JSON.stringify(beijing(minute))}], ['taTo', ${JSON.stringify(beijing(minute+60))}]]) {
      const [date, time] = stamp.split('T');
      document.getElementById(prefix + 'Date').value = date;
      const timeInput = document.getElementById(prefix + 'Time');
      timeInput.value = time;
      timeInput.dispatchEvent(new Event('input', {bubbles:true}));
    }
    document.getElementById('taMethod').value='';
    document.getElementById('taSummary').closest('details').open=true;
  })()`);
  await b.click('#taFilters button[type="submit"]');
  const idle="document.getElementById('taList').getAttribute('aria-busy')==='false'";
  await b.waitFor(idle+" && document.querySelectorAll('[data-ta-detail]').length===2");
  const statusResults={};
  for(const [status,ids,count] of [['candidate',[2,1],2],['insufficient',[],0],['not_hit',[3],0],['pending',[4],0],['',[4,3,2,1],2]]){
    const buttons=await b.evaluate("Object.fromEntries([...document.querySelectorAll('#taSummary [data-ta-status]')].map(e=>[e.dataset.taStatus,Number(e.querySelector('b').innerText)]))");
    assert.deepEqual(buttons,{candidate:2,insufficient:0,not_hit:1,pending:1,'':4});
    await b.click('#taSummary [data-ta-status="'+status+'"]');
    await b.waitFor(idle+" && document.querySelectorAll('[data-ta-detail]').length==="+ids.length);
    const returned=await b.evaluate("Array.from(document.querySelectorAll('#taList .ta-log-id'),cell=>Number(cell.textContent))");
    assert.deepEqual(returned,ids);
    const actualSelector='[data-ta-amount^="observed_consumption_not_loss|"]';
    const hasAmount=await b.evaluate("!!document.querySelector("+JSON.stringify(actualSelector)+")");
    assert.equal(hasAmount,count>0);
    statusResults[status||'all']={buttons,returned,hasActualAmount:hasAmount};
  }
  const fixed=await verifyDownload('fixed');
  await b.click('#taReset');
  await b.waitFor(idle+" && document.querySelectorAll('[data-ta-detail]').length===4");
  const today=await verifyDownload('today');
  return {statusResults,fixed,today};
}
async function verifyDownload(preset){
  const allowed=await b.evaluate("Array.from(document.querySelectorAll('#taList tbody tr')).find(r=>r.querySelector('.ta-log-id').textContent==='1').querySelector('[data-ta-select]').dataset.taSelect");
  await b.click('[data-ta-select="'+allowed+'"]');
  await b.evaluate("(()=>{document.getElementById('taExportNote').closest('details').open=true;const el=document.getElementById('taTarget');el.value='supplier-one.example';el.dispatchEvent(new Event('change',{bubbles:true}))})()");
  await b.click('#taExportConfirm');
  await b.click('#taCreateExport');
  await b.waitFor("!document.getElementById('taDownloadExport').disabled");
  const receiptText=await b.evaluate("document.getElementById('taExportResult').textContent");
  const receiptSHA256=receiptText.match(/SHA256 ([0-9a-f]{64})/)[1];
  const reportLoads="performance.getEntriesByType('resource').filter(e=>new URL(e.name).pathname==='/anomalies/token/detection/query').length";
  const before=await b.evaluate(reportLoads);
  const original=await b.evaluate('window.proofReport');
  const started=Date.now();
  await b.waitFor(reportLoads+">"+before+" && document.getElementById('taList').getAttribute('aria-busy')==='false'",40000);
  const refreshed=await b.evaluate('window.proofReport');
  await b.pause(Math.max(0,31000-(Date.now()-started)));
  assert.equal(original.from,refreshed.from);
  if(preset==='today')assert.ok(refreshed.to>original.to);else assert.equal(refreshed.to,original.to);
  assert.equal(await b.evaluate("document.getElementById('taExportResult').textContent"),receiptText);
  assert.equal(await b.evaluate("document.querySelectorAll('[data-ta-select]:checked').length"),1);
  const downloads=path.resolve(option('--scratch'),'downloaded-proof-'+preset);
  mkdirSync(downloads,{recursive:true});
  await b.call('Browser.setDownloadBehavior',{behavior:'allow',downloadPath:downloads},null);
  await b.click('#taDownloadExport');
  await b.waitFor("document.getElementById('taExportResult').textContent.includes('已下载')");
  for(let i=0;i<50&&!readdirSync(downloads).some(name=>name.endsWith('.zip'));i++)await new Promise(r=>setTimeout(r,100));
  const files=readdirSync(downloads).filter(name=>name.endsWith('.zip'));
  assert.equal(files.length,1);
  const downloadedSHA256=createHash('sha256').update(readFileSync(path.join(downloads,files[0]))).digest('hex');
  assert.equal(downloadedSHA256,receiptSHA256);
  return {original,refreshed,refreshElapsedMS:Date.now()-started,receiptSHA256,downloadedSHA256};
}
try{
  if(isolated){
    assert.notEqual(new URL(origin).port,'8204');
    const auth=await fetch(origin+'/test-only/token-session');
    assert.equal(auth.status,204);
    const raw=auth.headers.get('set-cookie').split(';')[0],at=raw.indexOf('=');
    await b.call('Network.setCookies',{cookies:[{name:raw.slice(0,at),value:raw.slice(at+1),httpOnly:true,url:origin+'/'}]});
  }else assert.equal(await b.authenticate(),200);
  if(isolated)await b.call('Page.addScriptToEvaluateOnNewDocument',{source:`const proofFetch=window.fetch;window.fetch=async(...args)=>{
    const r=await proofFetch(...args);
    if(new URL(args[0],location.href).pathname==='/anomalies/token/detection/query'){
      const {from,to}=JSON.parse(args[1].body);window.proofReport={from,to};
    }return r;
  };`});
  await b.call('Page.navigate',{url:origin+'/#tab=anomalies&view=token'});
  await b.waitFor("typeof window.monitorNavigate==='function'");
  await b.evaluate("window.monitorNavigate('anomalies',{view:'token'})");
  await b.waitFor("document.getElementById('tokenAnomalyTab').getAttribute('aria-selected')==='true' && document.getElementById('taUpdated').textContent.length>0 && document.getElementById('taList').getAttribute('aria-busy')==='false'");
  const check=await b.evaluate(`(async()=>{
    const view=document.getElementById('tokenAnomalyView'),date=Math.floor(Date.now()/1000);
    const h=await fetch('/anomalies/token/health').then(r=>r.json());
    const report=await fetch('/anomalies/token/detection/query',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({from:date-900,to:date,status:'candidate',limit:1})}).then(r=>r.json());
    return {image: (await fetch('/ready').then(r=>r.json())).image_version,firstCandidateAt:report.items?.[0]?.request.created_at,script:!!document.querySelector('script[src*="token-anomaly.js"]'),enabled:h.enabled,filterActive:!document.getElementById('taFilters').inert,error:!document.getElementById('taError').hidden, apiAvailable:report.available,visibleRows:view.querySelectorAll('[data-ta-detail]').length,candidates:report.summary?.candidate_requests,hasMore:report.has_more,requests:performance.getEntriesByType('resource').filter(x=>new URL(x.name).pathname.startsWith('/anomalies/token/')).length}
  })()`);
  assert.ok(check.script && check.filterActive && !check.error && check.apiAvailable && check.requests>0);
  if(args.includes('--image'))assert.equal(check.image,option('--image'));
  if(isolated){
    assert.equal(check.enabled,false);assert.equal(check.candidates,2);assert.equal(check.hasMore,true);
    assert.equal(check.visibleRows,4);
    await b.click('#taCandidateOnly');
    await b.waitFor("document.getElementById('taList').getAttribute('aria-busy')==='false' && document.querySelectorAll('[data-ta-detail]').length===2");
    const candidateCount=await b.evaluate("document.querySelectorAll('[data-ta-detail]').length");
    if(args.includes('--fixture-binary')){
      const digest=createHash('sha256');
      for await(const part of createReadStream(option('--fixture-binary')))digest.update(part);
      check.fixtureBinarySHA256=digest.digest('hex');
    }
    check.frozenPolicies={};
    for(let i=0;i<candidateCount;i++){
      const selector='[data-ta-detail="'+i+'"]';
      const rechecking=await b.evaluate("document.querySelector("+JSON.stringify(selector)+").closest('tr').innerText.includes('规则版本或生效参数已变化，保留事实正在复核')");
      await b.click(selector);
      await b.waitFor("document.getElementById('taDetail').open && document.getElementById('taDetailBody').innerText.includes('历史核算')");
      await b.click('.ta-detail-evidence > summary');
      const values=await b.evaluate("Object.fromEntries([...document.querySelectorAll('#taDetailBody dt')].map(el=>[el.innerText,el.nextElementSibling.innerText]))");
      assert.equal(values['涉及消费（quota）'],'9,007,199,254,740,993');
      const key=values['来源 / 消费编号'];
      if(key==='fixture / 1'){
        assert.equal(rechecking,false);
        assert.equal(values['输入计量放大阈值'],'20,000 Token，参考上界的 5 倍');
        assert.equal(values['历史对照最低样本数'],'20');
        assert.equal(values['冻结计价版本'],'newapi-rc26-half-up-v1');
        check.frozenPolicies[key]={threshold:values['输入计量放大阈值'],minimumHistory:values['历史对照最低样本数'],price:values['冻结计价版本'],rechecking};
        if(args.includes('--detail-screenshot')){mkdirSync(output,{recursive:true});await b.screenshot(path.join(output,'monitor-frozen-detail.png'))}
      }else{
        assert.equal(key,'fixture / 2');
        assert.equal(rechecking,true);
        assert.equal(values['判定阈值'],'此修订未记录');
        assert.equal(values['输入计量放大阈值'],undefined);
        check.frozenPolicies[key]={threshold:values['判定阈值'],rechecking};
      }
      if(i+1<candidateCount)await b.click('#taDetailClose');
    }
    assert.deepEqual(Object.keys(check.frozenPolicies).sort(),['fixture / 1','fixture / 2']);
    check.detailReconciles=true;
    check.detailStyles=await b.evaluate(`(()=>{
      const el=document.getElementById('taDetail'),style=getComputedStyle(el);
      return {background:style.backgroundColor,backdrop:getComputedStyle(el,'::backdrop').backgroundColor,themeSurfaceRGB:style.getPropertyValue('--crg-19202d').trim(),stylesheets:Object.fromEntries([...document.styleSheets].filter(s=>s.href).map(s=>[new URL(s.href).pathname,s.cssRules.length]))};
    })()`);
    for(const sheet of ['/theme-tokens.css','/theme.css','/token-anomaly.css'])assert.ok(check.detailStyles.stylesheets[sheet]>0,sheet);
    for(const color of [check.detailStyles.background,check.detailStyles.backdrop])assert.ok(!['transparent','rgba(0, 0, 0, 0)'].includes(color));
    assert.ok(check.detailStyles.themeSurfaceRGB);
    await b.click('#taDetailClose');
    await b.click('#taMore > summary');
    await b.input('#taSearchID','local-sample-request');
    await b.click('#taExactSearch button[type="submit"]');
    await b.waitFor("document.querySelectorAll('#taSearchResults button').length===3");
    check.searchMatches=3;
    await b.evaluate("document.getElementById('taAmounts').closest('details').open=true");
    const legacyAmount='[data-ta-amount^="input_upper_reference_v1|"]';
    await b.click(legacyAmount);
    await b.waitFor("document.getElementById('taMethod').value==='legacy_recorded_reference' && document.getElementById('taList').getAttribute('aria-busy')==='false' && document.querySelectorAll('[data-ta-detail]').length===1");
    check.frozenMethodDrilldown=true;
    check.navigationAndExport=await verifyStatusAndReceipt(check.firstCandidateAt);
  }
  assert.equal(b.exceptions.length,0);assert.equal(b.external.length,0);
  mkdirSync(output,{recursive:true});
  writeFileSync(path.join(output,'token-page.json'),JSON.stringify({scope:isolated?'isolated Monitor main-store fixture':'local Monitor',browser:b.version.product,...check},null,2)+'\n');
  console.log('Token UI confirmed authenticated access and local report reads.');
}finally{await b.close()}
