// Bill page: day / week / month / quarter / half-year / year bills share one
// list, one detail view and one download. It replaces the month-only list of
// portal.html. Monthly bills are still read and downloaded through their own
// API; amounts always come from an issued bill, never from a status reply.
(() => {
  const types = [['day', '日'], ['week', '周'], ['month', '月'], ['quarter', '季'], ['half', '半年'], ['year', '年']];
  const names = {day: '日账单', week: '周账单', month: '月度账单', quarter: '季度账单', half: '半年账单', year: '年度账单'};
  const hints = {
    day: '按北京时间自然日。昨天的账单通常在今天 0:30 后可以生成。',
    week: '每周从周一到周日，结束后可以生成。选择任意一天即可定位到所在的周。',
    month: '自然月结束后可以生成。',
    quarter: '由各月月度账单汇总，缺少的月份会自动补齐。',
    half: '由各月月度账单汇总，缺少的月份会自动补齐。',
    year: '由各月月度账单汇总，缺少的月份会自动补齐。'
  };
  const stateText = {available: '已生成', not_requested: '未生成', queued: '生成中', processing: '生成中', not_ready: '用量核对中', needs_review: '需人工核对', temporarily_unavailable: '生成失败', unreadable: '暂不可用'};
  const headers = {'X-Monthly-Statistics': 'nullable-v1', 'X-Monthly-Accounting': 'balance-correction-v1', 'X-Monthly-Display': 'cents-chain-v1'};
  const view = $('monthlyView');
  view.setAttribute('aria-label', '账单');
  const tabs = document.createElement('div');
  tabs.className = 'vnav'; tabs.id = 'billTypes'; tabs.setAttribute('role', 'tablist'); tabs.setAttribute('aria-label', '账单类型');
  tabs.style.cssText = 'margin-bottom:16px;max-width:100%;overflow-x:auto';
  tabs.innerHTML = types.map(([id, name]) => `<a role="tab" tabindex="0" style="white-space:nowrap" data-bill-type="${id}" aria-label="${name}账单">${name}<span class="bill-type-suffix">账单</span></a>`).join('');
  for (const old of view.children) old.hidden = true, old.style.display = 'none';
  const box = document.createElement('div');
  box.id = 'periodBox';
  box.innerHTML = `<div id="periodBar" style="display:flex;gap:12px;align-items:center;flex-wrap:wrap;margin-bottom:16px">
      <span id="periodPick" style="display:none;gap:12px;align-items:center"><label for="periodDay">选择日期</label><input type="date" id="periodDay"><button type="button" class="btn" id="periodOpen">查看 / 生成</button></span>
      <button type="button" class="btn" id="periodReload">刷新</button><span class="lognote" style="margin:0" id="periodHint"></span></div>
    <div id="periodDetailBar" style="display:none;gap:12px;margin-bottom:16px"><button type="button" class="btn" id="periodBack">← 返回账单列表</button><button type="button" class="btn p" id="periodDownload" disabled>下载账单（Excel）</button></div>
    <p id="periodStatus" role="status" aria-live="polite"></p><div class="card" style="padding:20px;overflow-x:auto" id="periodContent"></div>`;
  view.append(tabs, box);

  let type = 'month', epoch = 0, abort = null, timer = null, detail = null, items = [], nextAvailable = '', polls = 0, opening = 0;
  const watched = new Set(); // requested periods still being generated
  const status = text => { $('periodStatus').textContent = text; };
  const kindOf = period => period.slice(0, period.indexOf(':'));
  const valueOf = period => period.slice(period.indexOf(':') + 1);
  function reset() {
    epoch++; clearTimeout(timer); timer = null; watched.clear(); polls = 0;
    if (abort) abort.abort();
    abort = new AbortController(); detail = null;
    $('periodDownload').disabled = true;
    return {version: epoch, signal: abort.signal};
  }
  async function call(path, options) {
    const signals = [options.signal];
    if (typeof AbortSignal !== 'undefined' && AbortSignal.any && AbortSignal.timeout) signals.push(AbortSignal.timeout(60000));
    const response = await fetch(path, {credentials: 'same-origin', cache: 'no-store', ...options, signal: signals.length > 1 ? AbortSignal.any(signals) : signals[0], headers: {...headers, ...(options.headers || {})}});
    if (response.status === 401) { location.href = '/login'; throw new Error('请重新登录'); }
    return response;
  }
  async function json(path, options) {
    const response = await call(path, options);
    const data = await response.json().catch(() => null);
    if (!response.ok || !data) throw new Error((data && data.error) || '账单服务暂不可用，请稍后重试');
    return data;
  }
  // Browser network errors are English and differ by browser.
  const textOf = error => error.name === 'TimeoutError' ? '请求超时，请稍后重试' : error.name === 'TypeError' ? '网络中断，请检查网络后重试' : error.message;
  const fail = (run, error) => { if (run.version === epoch && error.name !== 'AbortError') status(textOf(error)); };
  // With the export center a bill is exported there instead of downloaded here.
  const viaCenter = () => typeof exportStatement === 'function', saveWord = () => viaCenter() ? '导出' : '下载';
  const busy = state => state === 'queued' || state === 'processing';

  function renderRow(item, range) {
    const ready = item.state === 'available', use = item.consumption, key = esc(item.period);
    const action = ready ? `<button type="button" class="btn" data-period-view="${key}">查看</button><button type="button" class="btn" data-period-save="${key}">${saveWord()}</button>` :
      busy(item.state) || item.state === 'unreadable' ? '—' : `<button type="button" class="btn" data-period-make="${key}">生成账单</button>`;
    const cell = (name, value, style = 'num') => `<td class="${style}" data-label="${name}">${value}</td>`;
    return `<tr data-period-row="${key}"><td class="bill-label">${esc(item.label)}</td>${range ? cell('起止日期', esc(item.from) + ' 至 ' + esc(item.to), '') : ''}` +
      cell('充值总额（元）', ready ? monthlyMoney(item.recharge_total) : '—') + cell('消费总额（元）', ready ? (use ? monthlyMoney(use.amount) : '待核验') : '—') +
      cell('请求次数', ready && use && use.requests != null ? esc(fmtNum(use.requests)) : '—') + cell('状态', stateText[item.state] || '未生成', 'bill-state') + `<td class="bill-act"><span class="bill-actions">${action}</span></td></tr>`;
  }
  function renderList() {
    const range = !['day', 'week', 'month'].includes(type); // the other labels already are the date range
    $('periodContent').innerHTML = `<table class="bill-list"><thead><tr><th>账单周期</th>${range ? '<th>起止日期（北京时间）</th>' : ''}<th class="num">充值总额（元）</th><th class="num">消费总额（元）</th><th class="num">请求次数</th><th class="bill-state">状态</th><th>操作</th></tr></thead><tbody>${
      items.map(item => renderRow(item, range)).join('') || `<tr><td colspan="${range ? 7 : 6}">目前还没有已结束的账单周期，首份账单可于 ${esc(nextAvailable)} 起生成</td></tr>`}</tbody></table>`;
  }
  async function readList(run) {
    const data = await json('/api/period-bills?type=' + type, {signal: run.signal});
    if (run.version !== epoch) return false;
    items = data.items; nextAvailable = data.next_available;
    if (type === 'day' || type === 'week') { // long periods end much earlier and must not move the date
      const input = $('periodDay');
      input.min = data.first || ''; input.max = data.last;
      if (!input.value || input.value < input.min || input.value > input.max) input.value = data.last;
    }
    renderList();
    return true;
  }
  async function loadList() {
    const run = reset();
    $('periodBar').style.display = 'flex'; $('periodDetailBar').style.display = 'none';
    $('periodPick').style.display = type === 'day' || type === 'week' ? 'inline-flex' : 'none';
    $('periodHint').textContent = hints[type];
    $('periodContent').innerHTML = ''; items = []; status('正在查询…');
    try {
      if (!await readList(run)) return;
      status('');
      for (const item of items) if (busy(item.state)) watched.add(item.period); // resume after a page reload
      watch(run);
    } catch (error) { fail(run, error); }
  }
  const labelOf = period => { const item = items.find(i => i.period === period); return item ? item.label : valueOf(period); };
  function setState(period, state) {
    const item = items.find(i => i.period === period);
    if (item && item.state !== state) { item.state = state; renderList(); }
  }
  // Several bills can be requested one after another; one timer follows them all.
  async function make(period) {
    const run = {version: epoch, signal: abort.signal};
    try {
      const data = await json('/api/period-bills/generate', {method: 'POST', signal: run.signal, headers: {'Content-Type': 'application/json', 'X-Usage-Bill-Request': '1'}, body: JSON.stringify({period})});
      if (run.version !== epoch) return;
      if (data.state === 'available') { void open(period); return; }
      setState(period, data.state); status(labelOf(period) + '：' + data.message);
      if (busy(data.state)) { watched.add(period); polls = 0; watch(run); }
    } catch (error) { fail(run, error); }
  }
  function watch(run) {
    if (timer || !watched.size || run.version !== epoch) return;
    if (polls++ >= 240) { status('账单仍在生成，已暂停自动刷新，可稍后点击刷新查看。'); return; }
    timer = setTimeout(() => { void poll(run); }, 3000);
  }
  async function poll(run) {
    const done = [];
    let failure = null;
    try {
      for (const period of [...watched]) {
        let data;
        // One failed check must not lose the result of the others.
        try { data = await json('/api/period-bills/status?period=' + encodeURIComponent(period), {signal: run.signal}); }
        catch (error) { if (error.name === 'AbortError') return; failure = error; continue; }
        if (run.version !== epoch) return;
        if (busy(data.state)) { if (watched.size === 1) status(labelOf(period) + '：' + data.message); continue; }
        watched.delete(period);
        if (data.state === 'available') done.push(period);
        else { setState(period, data.state); status(labelOf(period) + '：' + data.message); }
      }
      if (done.length) {
        const listed = done.every(period => items.some(item => item.period === period));
        if (!listed && !watched.size) { void open(done[done.length - 1]); return; } // an older day or week picked by date
        if (!await readList(run)) return;
        status(done.map(labelOf).join('、') + ` 的账单已生成，可查看或${saveWord()}。`);
      } else if (failure) status(textOf(failure));
    } catch (error) { fail(run, error); }
    if (run.version !== epoch) return;
    timer = null; watch(run);
  }
  async function open(period) {
    // The list keeps following other bills until this one has really opened.
    const run = {version: epoch, signal: abort.signal}, request = ++opening;
    status('正在查询…');
    try {
      const path = kindOf(period) === 'month' ? '/api/monthly-statement?month=' + valueOf(period) : '/api/period-bills/statement?period=' + encodeURIComponent(period);
      const reply = await json(path, {signal: run.signal});
      if (run.version !== epoch || request !== opening) return;
      reset();
      detail = {period, publication: reply.data.publication};
      $('periodBar').style.display = 'none'; $('periodDetailBar').style.display = 'flex';
      $('periodContent').innerHTML = renderMonthlyStatement(reply.data, reply.subscription || null);
      $('periodDownload').disabled = !detail.publication; status('');
    } catch (error) { fail(run, error); }
  }
  async function download(bill, button) {
    if (!bill || !bill.publication || button.disabled) return;
    if (viaCenter()) { await exportStatement(button, bill.period, bill.publication); return; }
    const version = epoch, month = kindOf(bill.period) === 'month';
    button.disabled = true; status('正在准备下载…');
    try {
      const query = new URLSearchParams(month ? {month: valueOf(bill.period), publication: bill.publication} : {period: bill.period, publication: bill.publication});
      const response = await call((month ? '/api/monthly-statement/download?' : '/api/period-bills/download?') + query, {signal: abort.signal});
      if (!response.ok) { const data = await response.json().catch(() => null); throw new Error((data && data.error) || '下载失败，请稍后重试'); }
      const blob = await response.blob();
      if (version !== epoch) return;
      const name = /filename\*=utf-8''([^;]+)/i.exec(response.headers.get('content-disposition') || '');
      const url = URL.createObjectURL(blob), link = document.createElement('a');
      link.href = url; link.download = name ? decodeURIComponent(name[1]) : `NexusAPI-${names[kindOf(bill.period)]}-${valueOf(bill.period)}.xlsx`; link.hidden = true;
      document.body.appendChild(link); link.click(); link.remove();
      setTimeout(() => URL.revokeObjectURL(url), 60000); status('已发起下载');
    } catch (error) { fail({version}, error); }
    finally { button.disabled = false; }
  }
  function select(next) {
    type = next;
    for (const tab of tabs.children) { const on = tab.dataset.billType === type; tab.classList.toggle('on', on); tab.setAttribute('aria-selected', String(on)); }
    void loadList();
  }
  // A week is identified by its Monday; the dates are plain calendar days.
  function pickedPeriod(day) {
    if (type !== 'week') return 'day:' + day;
    const at = new Date(day + 'T00:00:00Z');
    at.setUTCDate(at.getUTCDate() - (at.getUTCDay() + 6) % 7);
    return 'week:' + at.toISOString().slice(0, 10);
  }
  tabs.addEventListener('click', event => { const tab = event.target.closest('[data-bill-type]'); if (tab && (tab.dataset.billType !== type || detail)) select(tab.dataset.billType); });
  tabs.addEventListener('keydown', event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); event.target.click(); } });
  $('periodContent').addEventListener('click', event => {
    const button = event.target.closest('button');
    if (!button) return;
    if (button.dataset.periodView) void open(button.dataset.periodView);
    else if (button.dataset.periodSave) void download(items.find(item => item.period === button.dataset.periodSave), button);
    else if (button.dataset.periodMake) void make(button.dataset.periodMake);
  });
  $('periodContent').addEventListener('toggle', expandMonthlyTokens, true);
  $('periodOpen').addEventListener('click', () => {
    const input = $('periodDay');
    if (!input.value || input.value < input.min || input.value > input.max) { status('请选择 ' + input.min + ' 至 ' + input.max + ' 之间的日期'); return; }
    void make(pickedPeriod(input.value));
  });
  $('periodReload').addEventListener('click', () => { void loadList(); });
  $('periodBack').addEventListener('click', () => { void loadList(); });
  $('periodDownload').addEventListener('click', () => { void download(detail, $('periodDownload')); });
  loadMonthlyList = () => select(type); // the navigation opens the bill page through this name
})();
