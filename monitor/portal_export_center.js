// Export center: logs are exported by a background task and downloaded later.
(() => {
  const nav = document.getElementById('vnav');
  const link = document.createElement('a');
  link.dataset.v = 'exports';
  link.textContent = '导出中心';
  nav.appendChild(link);

  const style = document.createElement('style');
  style.textContent = `#exportsView{display:none}
#exportsView table{min-width:860px}#exportsView td{white-space:nowrap}#exportsView td.xc-title{white-space:normal;min-width:220px}
.xc-wrap{overflow-x:auto}.xc-bar{width:120px;height:6px;border-radius:4px;background:var(--panel);overflow:hidden;margin-top:5px}
.xc-bar span{display:block;height:100%;background:var(--accent)}.xc-sub{color:var(--muted);font-size:12px;font-weight:400;margin-top:3px}.xc-empty{padding:36px 14px;text-align:center;color:var(--muted)}
@media(max-width:600px){#exportsView table{min-width:0}#exportsView table,#exportsView tbody{display:block}#exportsView thead{display:none}
#exportsView tr{display:block;position:relative;padding:12px 14px;border-bottom:1px solid var(--border)}#exportsView tr:last-child{border-bottom:0}
#exportsView td{display:block;padding:2px 0;border:0;text-align:left}#exportsView td.xc-title{font-weight:600;min-width:0}
#exportsView td[data-label]::before{content:attr(data-label) "：";color:var(--muted)}#exportsView td.xc-none{display:none}#exportsView td.xc-act{margin-top:8px}#exportsView td.xc-empty{padding:24px 0;text-align:center}}`;
  document.head.appendChild(style);

  const section = document.createElement('section');
  section.id = 'exportsView';
  section.setAttribute('aria-label', '导出中心');
  section.innerHTML = `<p class="lognote">导出在后台进行，可以关闭页面，完成后回到这里下载。日志保留 7 天，账单保留 30 天，到期自动删除，可重新导出。</p>
<p id="xcMsg" class="msg err" role="status" aria-live="polite"></p>
<div class="card"><div class="xc-wrap"><table><thead><tr><th>导出内容</th><th>创建时间</th><th>状态</th><th class="right">条数</th><th class="right">文件大小</th><th>保留至</th><th>操作</th></tr></thead><tbody id="xcRows"></tbody></table></div></div>`;
  $('logsView').after(section);

  const pad = n => String(n).padStart(2, '0');
  const time = s => { if (!s) return '—'; const d = new Date((s + 28800) * 1000); return `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}`; };
  const size = b => b >= 1 << 30 ? (b / (1 << 30)).toFixed(2) + ' GB' : b >= 1 << 20 ? (b / (1 << 20)).toFixed(1) + ' MB' : Math.max(1, Math.round(b / 1024)) + ' KB';
  const names = { queued: '排队中', running: '导出中', ready: '可下载', failed: '导出未完成', cancelled: '已取消', expired: '已过期' };
  let timer = null, sequence = 0, shown = [];

  const left = s => { const h = Math.max(0, s - Date.now() / 1000) / 3600; return h >= 24 ? `剩 ${Math.floor(h / 24)} 天` : `剩 ${Math.max(1, Math.floor(h))} 小时`; };
  function row(t) {
    const active = t.state === 'queued' || t.state === 'running';
    const part = Math.min(100, Math.floor(100 * t.done / Math.max(1, t.total)));
    const state = t.state === 'running' ? `导出中 ${part}%<div class="xc-bar"><span style="width:${part}%"></span></div>` : esc(names[t.state] || t.state);
    const again = `<button type="button" class="btn" data-again="${esc(t.id)}">重新导出</button><button type="button" class="btn" data-remove="${esc(t.id)}">删除</button>`;
    let action = again; // failed, cancelled or expired
    if (t.state === 'ready') action = `<button type="button" class="btn p" data-get="${esc(t.id)}">下载</button>`;
    else if (active) action = `<button type="button" class="btn" data-stop="${esc(t.id)}">取消</button>`;
    const cell = (label, v, cls = '') => `<td data-label="${label}" class="${cls}${v === '—' ? ' xc-none' : ''}">${v}</td>`;
    return `<tr><td class="xc-title">${esc(t.title)}${t.detail ? `<div class="xc-sub">${esc(t.detail)}</div>` : ''}${t.state === 'failed' && t.reason ? `<div class="xc-sub">${esc(t.reason)}</div>` : ''}</td>${cell('创建时间', time(t.created_at))}${cell('状态', state)}`
      + cell('条数', t.rows || !active && t.total ? (+t.rows).toLocaleString('en-US') : '—', 'right')
      + cell('文件大小', t.state === 'ready' ? size(t.bytes) : '—', 'right')
      + cell('保留至', t.state === 'ready' ? `${time(t.expires_at)}<div class="xc-sub">${left(t.expires_at)}</div>` : t.state === 'expired' ? time(t.expires_at) : active ? `生成后 ${t.keep_days} 天` : '—')
      + `<td class="xc-act"><span class="bill-actions">${action}</span></td></tr>`;
  }

  async function call(path, method = 'GET') {
    const r = await fetch('/api/exports' + path, { method, headers: method === 'POST' ? { 'X-Usage-Bill-Request': '1' } : {} });
    if (r.status === 401) { location.href = '/login'; throw new Error('请重新登录'); }
    const d = await r.json().catch(() => ({}));
    if (!r.ok || !d.ok) throw new Error(d.error || '导出中心暂不可用，请稍后再试');
    return d;
  }

  async function load() {
    clearTimeout(timer);
    const mine = ++sequence;
    let wait = 15000;
    try {
      const { tasks } = await call('');
      if (mine !== sequence) return;
      shown = tasks;
      $('xcRows').innerHTML = tasks.length ? tasks.map(row).join('') : '<tr><td colspan="7" class="xc-empty">还没有导出任务。在“使用日志”或“账单”页点导出后，会显示在这里。</td></tr>';
      $('xcMsg').textContent = '';
      if (tasks.some(t => t.state === 'queued' || t.state === 'running')) wait = 4000;
    } catch (e) {
      if (mine !== sequence) return;
      $('xcMsg').textContent = e.message;
      if ($('xcRows').querySelector('[data-wait]')) $('xcRows').innerHTML = '';
    }
    if (view === 'exports') timer = setTimeout(load, wait);
  }

  $('xcRows').addEventListener('click', async e => {
    const b = e.target.closest('button');
    if (!b) return;
    b.disabled = true;
    try {
      if (b.dataset.get) {
        const { url } = await call(`/${b.dataset.get}/download`);
        const a = document.createElement('a');
        a.href = url; a.rel = 'noreferrer'; a.hidden = true;
        document.body.appendChild(a); a.click(); a.remove();
        b.disabled = false;
      } else if (b.dataset.again) { // the new task takes the place of the old one
        await call('?' + shown.find(t => t.id === b.dataset.again).query, 'POST');
        await call(`/${b.dataset.again}/remove`, 'POST');
        load();
      } else {
        await call(b.dataset.remove ? `/${b.dataset.remove}/remove` : `/${b.dataset.stop}/cancel`, 'POST');
        load();
      }
    } catch (err) { $('xcMsg').textContent = err.message; b.disabled = false; }
  });

  const before = showView;
  showView = v => {
    const mine = v === 'exports';
    before(v);
    section.style.display = mine ? 'block' : 'none';
    if (mine) {
      for (const id of ['ovBar', 'logsBar', 'statBar', 'listView', 'detail', 'logsView', 'monthlyView']) $(id).style.display = 'none';
      // Not the list of the last visit: its first row is no longer the newest export.
      $('xcRows').innerHTML = '<tr><td colspan="7" class="xc-empty" data-wait>加载中…</td></tr>';
      load();
    } else { clearTimeout(timer); sequence++; }
  };
  nav.querySelectorAll('a').forEach(a => { a.onclick = () => showView(a.dataset.v); });

  // Both exports become tasks.
  let sending = false;
  const button = $('expBtn'), bill = $('billBtn');
  button.textContent = '⬇ 导出日志';
  // Not the bill of the bill page: a list of every charge.
  const filters = syncDomainFilters;
  syncDomainFilters = () => { filters(); bill.textContent = bill.textContent.replace(/导出账单(?!明细)/, '导出账单明细'); };
  bill.textContent = bill.textContent.replace(/导出账单(?!明细)/, '导出账单明细');
  bill.title = bill.title.replace('导出消费账单', '导出账单明细');
  // The customer stays on the page; going to the export center is their choice.
  const say = (title, text, sub, go) => {
    $('expBar').style.display = 'none';
    $('expTitle').textContent = title; expStatus(text, sub);
    const a = $('expAction'), close = $('expCancel');
    a.hidden = !go; a.classList.add('p'); a.style.order = 1;
    a.textContent = '前往导出中心'; a.onclick = () => { closeExp(); showView('exports'); };
    close.disabled = false; close.textContent = go ? '留在当前页' : '关闭'; close.onclick = closeExp;
    $('expMask').style.display = 'flex';
    (go ? a : close).focus();
  };
  const submit = async (b, name, days, query) => {
    if (sending) return;
    const label = b.textContent;
    sending = true; button.disabled = bill.disabled = true; b.textContent = '提交中…';
    try {
      await call('?' + query(), 'POST');
      say('已开始导出', `${name}正在后台生成，完成后可在“导出中心”下载。`, `您可以继续其他操作或关闭页面，不影响导出。文件生成后保留 ${days} 天。`, true);
    } catch (e) { say('导出未提交', e.message, ''); } finally { sending = false; button.disabled = bill.disabled = false; b.textContent = label; }
  };
  const records = (b, name, days, query) => {
    if (memberUnsure($('logMember').value)) say('暂时无法导出', MEMBER_WAIT, '');
    else submit(b, name, days, query);
  };
  button.onclick = () => records(button, '日志', 7, () => logQuery());
  bill.onclick = () => records(bill, '账单明细', 30, () => {
    if (!merged()) return logQuery() + '&format=bill-v1';
    if (!logDomains().includes(BILL_DOMAIN)) throw new Error(`该成员没有 ${BILL_DOMAIN} 的消费记录`);
    return logQuery(BILL_DOMAIN) + '&format=bill-v1';
  });
  // Used by the bill page for its day to year bills.
  window.exportStatement = async (b, period, publication) => {
    b.disabled = true;
    await submit(b, '账单', 30, () => new URLSearchParams({ period, publication }).toString());
    b.disabled = false;
  };
  if ($('periodDownload')) $('periodDownload').textContent = '导出账单（Excel）';
  if ($('monthlyDownload')) {
    $('monthlyDownload').textContent = '导出账单（Excel）';
    $('monthlyDownload').onclick = () => { if (monthlyDetail) exportStatement($('monthlyDownload'), 'month:' + monthlyDetail.month, monthlyDetail.publication); };
  }
  if ($('billResumeBtn')) $('billResumeBtn').hidden = true;
  const tip = document.querySelector('.exp-help .tip');
  tip.innerHTML = tip.innerHTML.replace(/<b>使用日志 CSV<\/b>[^]*?· 时间为北京时间/, '<b>使用日志</b>\n        · 按当前筛选条件导出全部记录，时间范围最长一年<br>\n        · 提交后在后台生成，到“导出中心”下载；不超过 5 万条为一个 CSV，超过时每天一个 CSV、打包成 zip<br>\n        · 文件保留 7 天，到期自动删除<br>\n        · 时间为北京时间');
  const billTip = $('billHelp');
  billTip.innerHTML = billTip.innerHTML.replace('消费账单 CSV', '账单明细').replace(/· 超过 5 万条请缩小时间范围[^]*$/, '· 与日志一样在后台生成；每天一个明细 CSV，另附一份按日期、账户、令牌、模型的汇总');
  const note = [...document.querySelectorAll('#logsView .lognote')].pop();
  note.innerHTML = note.innerHTML.replace(/· CSV 单次最多导出 5 万条[^]*$/, '· 日志导出在后台进行，完成后到“导出中心”下载，文件保留 7 天');
})();
