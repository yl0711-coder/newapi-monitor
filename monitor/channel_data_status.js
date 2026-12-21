/* Business values stay numeric. Quiet freshness notes accompany upstream
 * amounts; diagnostic details live on the sync page. Never promote partial coverage to complete. */
(()=>{
'use strict';
const esc=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const time=value=>value?new Date(Number(value)*1000).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false}):'未知';
const known=value=>value!==null&&value!==undefined&&value!==''&&Number.isFinite(Number(value));
// Select a separately scoped bill only for an unsupported time boundary, never
// to conceal an invalid amount or overlapping buckets in the exact report.
function billView(domain){
  const exact=domain.upstream_usage||{};
  const daily=exact.integrity_status==='window_mismatch'?domain.natural_day_bill:null;
  return {usage:daily?.usage||exact,daily};
}
function billRangeNote(daily){
  if(!daily)return '';
  const usage=daily.usage||{},until=usage.data_until||daily.to_ts;
  return `${time(daily.from_ts)} → ${time(until)}（北京时间）；${usage.complete?'':'已取得账单合计；'}非所选小时区间金额`;
}
const billSyncLabels={
  reconnect:'消费同步已暂停',error:'消费同步失败',stale:'消费同步延迟',
  global_off:'消费同步已暂停',disabled:'消费同步已停用',unsupported:'暂不支持消费同步',
  queued:'消费待更新',pending:'消费待更新',paging:'消费待更新',backfilling:'消费待更新',
};
function billSyncTime(value){
  const ts=Number(value),date=new Date(ts*1000);
  if(!Number.isFinite(ts)||ts<=0||!Number.isFinite(date.getTime()))return '';
  return date.toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false});
}
// Freshness is supplied by the backend using the same limit as balance alerts.
// Never hide a known old balance, or mistake a disabled/failed worker for current data.
function balanceSnapshot(account={}){
  const hasBalance=known(account.balance_usd),phase=account.balance_effective_status||account.status;
  const verified=hasBalance&&account.balance_fresh===true&&phase==='ok'&&account.enabled!==false&&account.balance_worker_enabled!==false;
  if(verified)return {known:true,verified:true,note:''};
  let label='余额时效待确认';
  if(!hasBalance)label='余额尚未取得';
  else if(account.enabled===false||phase==='disabled')label='余额同步已停用';
  else if(['paused','reconnect','global_off'].includes(phase)||account.balance_worker_enabled===false)label='余额同步已暂停';
  else if(phase==='error')label='余额同步失败';
  else if(account.balance_fresh===false||phase==='stale'||phase==='pending'||phase==='queued')label='余额待更新';
  const synced=billSyncTime(account.last_success_at);
  return {known:hasBalance,verified:false,note:[label,hasBalance&&synced?`最近同步 ${synced}（北京）`:'','近期余额请到上游官网核对'].filter(Boolean).join(' · ')};
}
function billSyncNote(domain){
  const account=domain.upstream||{},usage=billView(domain).usage;
  if(!account.configured&&!usage.available)return '';
  const phase=account.usage_effective_status||account.usage_tail_phase||account.usage_status;
  let label=billSyncLabels[phase]||'';
  if(!account.configured)label='消费同步未配置';
  else if(account.usage_sync_enabled===false)label='消费同步未开启';
  else if(account.usage_worker_enabled===false)label='消费同步已暂停';
  if(!label){
    if(!usage.available)label='暂无区间消费账单';
    else if(usage.provisional)label=account.provider==='openox'?'上游估算待结算':account.provider==='volcengine'?'火山账单待结算':account.provider==='tencent'?'腾讯云账单待结算':'消费待日账单核对';
    else if(usage.complete!==true)label='区间消费尚未同步完整';
    else if(account.usage_fresh===false)label='消费同步延迟';
    else if(account.usage_fresh!==true)label='消费同步时效待确认';
  }
  if(!label)return '';
  // Account watermark describes recent synchronization, even for a completed
  // historical selection. Never substitute that selection's end timestamp.
  const until=billSyncTime(account.usage_data_until),synced=billSyncTime(account.usage_last_success_at);
  const stamp=until?`消费截至 ${until}（北京）`:synced?`最近同步 ${synced}（北京）`:'';
  return [label,stamp,'近期消费请到上游官网核对'].filter(Boolean).join(' · ');
}
const integrityReasons={
  overlapping_buckets:'账单时间桶重叠，金额未计入汇总',
  invalid_amount:'账单金额非法，金额未计入汇总',
  window_mismatch:'自然日账单无法精确拆分至所选区间；请选已结束的完整自然日核对',
};
const usageSyncReasons={
  reconnect:'同步因认证或权限异常暂停；可在账户配置中检测并恢复，凭证确实失效时再更新配置',
  stale:'消费同步水位已陈旧，已有历史账单不代表后续数据仍在更新',
  error:'消费同步失败，请检查上游错误；已有历史账单不代表同步恢复',
  global_off:'消费同步采集器未开启，当前仅有历史数据',
  disabled:'该账户消费同步已停用，当前仅有历史数据',
  unsupported:'当前上游接口不支持消费同步',
};
const internalReasonLabels={
  source_incomplete:'所选区间内部账号用量依据未齐，请查看采集进度',
  mixed_usage:'客户与内部账号存在混合用量，暂不能精确拆分；不会按请求数估算',
  pairing_unverified:'内部账号成本配对尚未核验，需要检查配对依据',
  ownership_unknown:'部分未核验成本缺少历史上游归属，暂不能限定影响账户',
  amount_inconsistent:'内部账号成本大于同口径上游原账单，扣除结果停止发布',
};
function internalCostReasons(usage){
  if(['complete','not_configured','outside_closure'].includes(usage.internal_filter_status))return [];
  const codes=Array.isArray(usage.internal_filter_reasons)?usage.internal_filter_reasons:[];
  if(codes.length)return [...new Set(codes)].map(code=>internalReasonLabels[code]||'内部账号成本核验状态待确认');
  if(usage.internal_filter_status==='inconsistent')return [internalReasonLabels.amount_inconsistent];
  return ['内部账号成本核验状态待确认；不代表普通回填完成即可恢复'];
}
// The latest hours of a provisional bill may still be in the upstream's
// settlement or our hourly sync; a wider gap is reported as an issue.
// Tencent Cloud charges an hour up to about six hours later.
const provisionalTailHours=provider=>provider==='tencent'?8:2;
function provisionalBillReason(account){
  return account.provider==='openox'?'OpenOx 含上游估算记录，金额暂定；不会根据单价重建扣款':account.provider==='volcengine'?'火山引擎最近一天的账单仍在出账，金额会随复核更新；结束 24 小时后定稿':account.provider==='tencent'?'腾讯云最近 24 小时的账单可能仍有补扣，金额会随复核更新':'春秋当前日小时金额来自已采集明细，尚待跨日后与日账单总数核对；迟到或修正记录可能更新金额';
}
// pendingBills lists accounts whose only open item is a still-settling bill.
function pendingBills(report){
  const pending=[];
  issues(report,pending);
  return pending;
}
function issues(report,pending){
  const rows=[],coverage=report?.meta?.data_coverage;
	const internal=report?.internal_accounts||{};
	if(internal.enabled&&report.internal_scope_complete!==true){
		const detail=report.internal_scope_complete===false?'所选区间内部账号用量依据未齐':'所选区间内部账号覆盖状态待确认';
		rows.push({scope:'内部账号过滤',detail:detail+'；全局同步进度不代表所选区间的成本已核验。'});
	}
  for(const w of report?.data_warnings||[]){
    const hours=(w.hours||[]).map(h=>time(h)).join('、');
    rows.push({scope:`渠道 #${w.channel_id} · ${w.group||'未标记服务分组'}`,detail:`内部账号用量比渠道采样多 ${w.missing_requests||0} 次请求、${w.missing_tokens||0} Tokens，说明这段时间渠道采样缺失；该行已按 0 显示，实际用量偏低。${hours?'缺口小时：'+hours+(w.hours_truncated?' 等':'')+'。':(w.hours_truncated?'缺口小时较多，未逐一列出。':'')}需要补采这些小时。`});
  }
  if(!coverage||coverage.complete!==true||coverage.provisional_seconds>0){
    const detail=coverage?`已确认 ${coverage.completed_hours||0}/${coverage.expected_hours||0} 小时；缺少 ${coverage.missing_hours||0} 小时`:'覆盖状态未返回';
    const pending=coverage?.latest_hour_pending?`；最新小时 ${time(coverage.pending_hour_ts)} 尚在汇总，并非已确认丢失`:'';
    rows.push({scope:'用户侧用量',detail:detail+pending+'。请求数、Tokens、消费及占比按现有记录计算，可能低于最终值。'});
  }
  for(const domain of report?.domains||[]){
    const account=domain.upstream||{},usage=billView(domain).usage,reasons=[],pendingReasons=[];
    if(!account.configured||account.sync_paused){
      continue;
    }
    if(domain.missing_rate_channels>0)reasons.push(`${domain.missing_rate_channels} 个启用渠道缺少倍率配置，不能据此核验渠道成本`);
    const balance=balanceSnapshot(account);
    if(!balance.known)reasons.push('余额未取得，未计入余额汇总');
    else if(!balance.verified)reasons.push(balance.note+'；当前展示最近一次已取得余额');
    if(account.usage_sync_enabled){
      if(!usage.available)reasons.push(integrityReasons[usage.integrity_status]||'所选区间暂无消费账单，未计入消费汇总');
      else{
        const integrity=usage.integrity_status||'complete';
        if(integrity!=='complete')reasons.push(integrityReasons[integrity]||'账单校验未通过，金额未计入汇总');
        else{
          if(!known(usage.cost_usd))reasons.push('消费金额未返回，未计入消费汇总');
          // A provisional bill is the upstream's still-settling latest day: an
          // expected state, not a data fault. It is noted apart from the issue
          // count unless real gaps remain (more than the latest two hours).
          if(usage.provisional)pendingReasons.push(provisionalBillReason(account));
          const gap=(usage.expected_hours||0)-(usage.completed_hours||0);
          if(!usage.complete&&(!usage.provisional||gap>0)){
            const coverage=`账单已覆盖 ${usage.completed_hours||0}/${usage.expected_hours||0} 小时，汇总仅含已校验金额`;
            if(usage.provisional&&gap<=provisionalTailHours(account.provider))pendingReasons.push(coverage);
            else reasons.push(coverage);
          }
          if(!usage.adjusted_cost_available)reasons.push(usage.adjusted_cost_status==='subscription_cost_unallocated'?'OpenOx 用量含订阅抵扣，未完成现金成本分摊，不计入修正成本':usage.adjusted_cost_status==='bucket_boundary_ambiguous'?'充值比例在账单桶中途变化，修正消费无法精确拆分':'缺少对应时段充值比例证据，未计入修正消费汇总');
          else if(!known(usage.adjusted_cost_usd))reasons.push('修正消费金额未返回，未计入修正消费汇总');
          reasons.push(...internalCostReasons(usage));
        }
      }
    }
    else if(domain.enabled_channels>0)reasons.push('消费日志同步未开启，仅有余额不能核验成本');
    if(account.usage_sync_enabled){
      const syncReason=usageSyncReasons[account.usage_effective_status||account.usage_status];
      if(syncReason)reasons.push(syncReason);
    }
    if(reasons.length)rows.push({scope:domain.domain,detail:[...reasons,...pendingReasons].join('；')});
    else if(pendingReasons.length&&pending)pending.push({scope:domain.domain,detail:pendingReasons.join('；')});
  }
  return rows;
}
function note(report){
  const gaps=(report?.data_warnings||[]).length;
  const warning=(gaps?`有 ${gaps} 个渠道×分组的采样数据缺失（内部账号用量多于渠道采样），相关用量偏低，明细见数据同步状态。`:'')+(issues(report).length?'金额及用量按现有记录统计，后续可能更新。':'');
  return `<p class="cm-data-note">${warning}<a href="#tab=sync">查看数据同步状态</a></p>`;
}
function render(report){
  if(report?.enabled===false)return '<p class="muted">渠道用量未启用，无法核验区间覆盖。</p>';
  const rows=issues(report),meta=report?.meta||{};
  const unconfigured=(report?.domains||[]).filter(d=>!d.upstream?.configured&&d.enabled_channels>0);
  const paused=(report?.domains||[]).filter(d=>d.upstream?.configured&&d.upstream?.sync_paused);
  const outsideClosure=(report?.domains||[]).filter(d=>d.upstream?.configured&&!d.upstream?.sync_paused&&billView(d).usage?.internal_filter_status==='outside_closure');
  const closureNote=outsideClosure.length?`<p class="muted">${outsideClosure.length} 个上游未纳入渠道成本闭环试点，内部测试账号的成本无法从这些上游账单中扣除；成本按上游原账单统计（含内部测试成本），不作为数据异常。</p>`:'';
  const pausedNote=paused.length?`<p class="muted">${paused.length} 个上游已标记停止使用、没有启用渠道且 48 小时内无调用，已暂停自动同步余额和日志，不作为同步故障：${esc(paused.map(d=>d.domain).join('、'))}。</p>`:'';
  const configurationNote=unconfigured.length?`<p class="muted">${unconfigured.length} 个上游未配置，暂不采集，不作为同步故障；有消费而成本未知的部分不能按零成本核算。</p>`:'';
  const settling=pendingBills(report);
  const settlingNote=settling.length?`<p class="muted">${settling.length} 个上游当日账单仍在结算，金额暂定、后续可能更新，不作为数据异常：${esc(settling.map(row=>row.scope).join('、'))}。</p>`:'';
  const dailyNotes=(report?.domains||[]).filter(domain=>billView(domain).daily).map(domain=>`<p class="muted">${esc(domain.domain)}：${esc(billRangeNote(billView(domain).daily))}。上游按自然日出账，渠道卡片单独展示，不计入精确区间汇总。</p>`).join('');
  return `<p class="muted">渠道管理当前日期范围（全部账户）：${esc(time(meta.from_ts))} → ${esc(time(meta.to_ts))}（结束时间不含）。仅检查本地数据，不触发补数。</p>`+
    (rows.length?`<div class="sync-status bad">${rows.length} 项数据异常 / 待核验</div><div class="sync-upstream-list">${rows.map(row=>`<article class="sync-upstream-account"><b class="sync-upstream-error">${esc(row.scope)}</b><p class="sync-upstream-error">${esc(row.detail)}</p></article>`).join('')}</div>`:'<span class="sync-status ok">用量覆盖与可用账单校验通过</span>')+settlingNote+closureNote+pausedNote+configurationNote+dailyNotes;
}
window.channelDataStatus={issues,pendingBills,note,render,known,billView,billRangeNote,billSyncNote,balanceSnapshot};
})();
