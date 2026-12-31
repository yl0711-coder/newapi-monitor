import assert from 'node:assert/strict';

const expectations=[
  ['99','sufficient'],['120','sufficient'],['80','sufficient'],['4999','low'],['49999','low'],['50','sufficient'],
  ['huge','sufficient'],['100','sufficient'],['100001','sufficient'],['10001','sufficient'],['zero','low'],['negative','low'],
  ['grouped','sufficient'],['grouped-partial','partial'],
  ['missing','partial'],['stale','partial'],['deleted','partial'],
  ['sparse','daily_spend_unknown'],['zero-baseline','daily_spend_unknown'],['weekend','sufficient'],
];
export const balanceCases=expectations.map(([name])=>name);
const dollars=value=>'$'+value.toFixed(2);
const reportReads="performance.getEntriesByName(location.origin+'/customer-health/report').length";

function assertMembers(source,rendered){
  assert.equal(rendered.length,source.length);
  for(const [i,{balance}] of source.entries()){
    const formatted=balance.usd?.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
    assert.equal(rendered[i].amount,formatted==null?'未取得':'$'+formatted);
    if(balance.captured_at>0)assert.match(rendered[i].label,/最后核实/);
    if(balance.state==='stale')assert.match(rendered[i].label,/旧余额/);
    if(balance.state==='not_found')assert.match(rendered[i].label,/账户不存在/);
  }
}

function checkCell(source,report,cell){
  const b=source.company_balance, members=source.members;
  const verified=members.filter(m=>m.balance?.state==='current'&&m.balance.quota!=null&&m.balance.captured_at>0);
  const subtotal=verified.reduce((total,m)=>total+m.balance.usd,0);
  assert.equal(b.verified_members,verified.length);
  assert.equal(b.members,members.length);
  assert.equal(b.verified_usd==null?null:dollars(b.verified_usd),verified.length?dollars(subtotal):null);
  assert.equal(cell.amount,verified.length?'$'+subtotal.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2}):null);
  assert.equal(cell.red,b.state==='low');
  assert.ok(cell.notes && !cell.text.includes('今日比较') && !cell.text.includes('低于今日已用'));
  if(b.state==='low')assert.match(cell.notes,/余额不足典型全天消耗的 50%/);
  if(b.state==='partial')assert.ok(cell.notes.includes('已核实 '+verified.length+'/'+members.length));
  if(b.state==='daily_spend_unknown')assert.match(cell.notes,/日耗待判断/);
  if(b.state==='no_members')assert.match(cell.text,/无有效成员/);
  const pattern=source.spend_pattern,median=pattern[pattern.day_type].full.median_usd;
  if(b.state==='low'||b.state==='sufficient'){
    assert.ok(median>0);
    const quota=verified.reduce((sum,m)=>sum+BigInt(m.balance.quota),0n);
    assert.equal(cell.red,2n*quota<BigInt(median*500000));
    assert.ok(cell.title.includes((pattern.day_type==='weekend'?'周末':'工作日')+'典型全天净消耗 '+dollars(median)));
  }
  assert.equal(cell.spendLow,pattern.low);
  const stability=source.metrics_ready!==false?source.stability_pct:null;
  assert.equal(cell.stability,stability==null?'—':stability.toFixed(1)+'%');
  assert.equal(cell.redRow,stability!=null&&stability<(report.red_threshold??90));
}

export async function checkCompanyBalances(browser,origin,reports,setCase,capture){
  const b=browser,records=[];
  await b.call('Page.navigate',{url:origin+'/'});
  await b.waitFor("document.querySelectorAll('td.ch-company-balance').length>=2");
  const alpha=reports['99'].rows.find(r=>r.company==='Alpha');
  const row='[data-ch-row="'+alpha.group_id+'"]';
  await b.click(row+' .ch-company-toggle');
  await b.waitFor("!!document.querySelector('.ch-member .ch-balance')");
  for(const [name,expectedState] of expectations){
    const report=reports[name],start=Date.now();
    if(records.length){
      const count=await b.evaluate(reportReads);
      await b.evaluate(`(() => {
        window.balanceReportRendered=false;
        const observer=new MutationObserver(()=>{
          if(${reportReads}<=${count})return;
          observer.disconnect();window.balanceReportRendered=true;
        });
        observer.observe(document.getElementById('chRows'),{childList:true});
      })()`);
      setCase(name);
      // Recharging above the boundary must clear the red cell on the real
      // 60-second dashboard timer, while the same company's details stay open.
      if(name!=='50')await b.click('#chRefresh');
      await b.waitFor('window.balanceReportRendered',name==='50'?75000:8000);
    }
    const rows=await b.evaluate(`(() => [...document.querySelectorAll('[data-ch-row]')].map(row=>{
      const cell=row.querySelector('td.ch-company-balance'),detail=row.nextElementSibling;
      return {id:Number(row.dataset.chRow),amount:cell.querySelector('b')?.textContent??null,
        text:cell.innerText,notes:row.querySelector('.ch-company .ch-balance-notes')?.innerText,title:cell.title,red:cell.classList.contains('ch-balance-low'),color:getComputedStyle(cell).color,
        redRow:row.classList.contains('lc-err'),spendLow:!!row.querySelector('[data-ch-low]'),
        stability:row.querySelector('.ch-stability').innerText,expanded:row.querySelector('.ch-company-toggle').getAttribute('aria-expanded')==='true',
        members:detail?.classList.contains('lc-detail')?[...detail.querySelectorAll('.ch-member .ch-balance')].map(el=>({amount:el.querySelector('b').textContent,label:el.innerText})):[]};
    }))()`);
    const a=report.rows.find(r=>r.company==='Alpha'),beta=report.rows.find(r=>r.company==='Beta');
    const alphaCell=rows.find(r=>r.id===a.group_id),betaCell=rows.find(r=>r.id===beta.group_id);
    assert.equal(a.company_balance.state,expectedState,name);
    checkCell(a,report,alphaCell);checkCell(beta,report,betaCell);
    assert.ok(alphaCell.expanded);assertMembers(a.members,alphaCell.members);
    if(name==='99'||name==='100'||name==='100001'||name==='10001'){
      const daily=r=>r.spend_pattern.weekday.full.median_usd;
      assert.equal(daily(a),100);assert.equal(daily(beta),20);
      assert.equal(a.company_balance.verified_usd,{'99':99,'100':100,'100001':100.001,'10001':100.01}[name]);
      assert.equal(beta.company_balance.verified_usd,100);assert.equal(betaCell.red,false);
      assert.equal(alphaCell.spendLow,true);assert.equal(alphaCell.redRow,true);
      assert.equal(alphaCell.stability,'80.0%');
      if(alphaCell.red)assert.notEqual(alphaCell.color,betaCell.color);
    }
    if(name==='zero')assert.equal(a.company_balance.verified_usd,0);
    if(name==='negative')assert.ok(a.company_balance.verified_usd<0);
    if(name==='weekend'){
      assert.equal(a.spend_pattern.day_type,'weekend');assert.equal(a.spend_pattern.weekend.full.median_usd,10);
      assert.equal(a.company_balance.verified_usd,100);
    }
    if(name==='50'){
      const before=records.at(-1).alpha;
      assert.equal(before.amount,'$50.00');assert.equal(alphaCell.amount,'$50.00');
      assert.equal(before.red,true);assert.equal(alphaCell.red,false);
      for(const field of ['stability','redRow','spendLow'])assert.equal(alphaCell[field],before[field]);
    }
    if(name==='grouped'||name==='grouped-partial'){
      assert.equal(alphaCell.amount,'$1,234.50');
      if(name==='grouped')assert.ok(alphaCell.members.some(m=>m.amount==='$0.00'));
      else assert.match(alphaCell.text,/已核实小计\s+\$1,234\.50/);
    }
    if(['100','100001','49999','50','huge'].includes(name))await capture(name);
    records.push({name,refresh:!records.length?'initial':name==='50'?'automatic':'manual',elapsed_ms:Date.now()-start,alpha:alphaCell,beta:betaCell});
  }
  assert.deepEqual(b.exceptions,[]);assert.deepEqual(b.external,[]);
  return records;
}
