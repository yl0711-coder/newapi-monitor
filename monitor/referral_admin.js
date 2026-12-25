'use strict';
(() => {
  const byId = id => document.getElementById(id);
  const status = byId('referral-status');
  let agency = null, action = null, generation = 0, directoryGeneration = 0, clearTimer = null;
  let uncertain = false, writing = false, accountReady = false, active = true;
  const agencyButtons = [], actionButtons = [];
  let agencyCursor = '', accountCursor = '';
  const clearSecret = () => { clearTimeout(clearTimer); byId('referral-secret').value = ''; byId('referral-delivery').hidden = true; };
  const controls = () => {
    byId('referral-create-section').hidden = !active || !accountReady || !agency?.enabled;
    byId('referral-create').querySelector('button').disabled = !active || !accountReady || !agency?.enabled || writing || uncertain;
    byId('referral-command').querySelector('button').disabled = !active || !accountReady || writing || uncertain;
    byId('referral-cancel').disabled = writing;
    byId('referral-more-agencies').disabled = writing || !active;
    byId('referral-more-accounts').disabled = writing || !active;
    for (const button of agencyButtons) button.disabled = writing || !active;
    for (const button of actionButtons) button.disabled = writing || uncertain || !accountReady || !active;
  };
  const resetDraft = () => { byId('referral-create').reset(); byId('referral-command').reset(); byId('referral-action').close(); action = null; };
  const csrf = () => document.cookie.split('; ').find(v => v.startsWith('__Host-monitor_referral_csrf='))?.split('=')[1] || '';
  const request = async (path, body) => {
    const key = body ? crypto.randomUUID() : '';
    let response;
    try { response = await fetch('/api/referral/v1' + path, { method: body ? 'POST' : 'GET', credentials: 'same-origin', cache: 'no-store', headers: body ? { 'Content-Type': 'application/json', 'X-Referral-CSRF': csrf(), 'Idempotency-Key': key } : {}, body: body ? JSON.stringify(body) : undefined }); }
    catch { if (body) { uncertain = true; throw new Error('操作结果不明，请勿重复提交。请联系管理员核查；操作号：' + key); } throw new Error('读取失败，请稍后重试'); }
    let value;
    try { value = await response.json(); } catch { if (body) uncertain = true; throw new Error(body ? '操作结果待核查，请勿重复提交；操作号：' + key : '服务暂不可用'); }
    if (!response.ok) { if (value.code === 'RECONCILE') uncertain = true; throw new Error((value.error || '操作失败') + (uncertain ? '；操作号：' + key : '')); }
    return value;
  };
  const node = (tag, text) => { const n = document.createElement(tag); n.textContent = text; return n; };
  const delivery = value => {
    if (!active) return;
    clearSecret();
    if (!value.activation_token) { status.textContent = '已处理；重放不会再次提供激活材料。丢失时需重新核验并重置。'; return; }
    byId('referral-secret').value = value.activation_token;
    byId('referral-expiry').textContent = '有效期至：' + new Date(Number(value.expires_at) * 1000).toLocaleString('zh-CN') + '；本页60秒后自动清除显示。';
    byId('referral-delivery').hidden = false; clearTimer = setTimeout(clearSecret, 60000);
  };
  async function accounts(after = '', keepDelivery = false) {
    if (!agency || !active) return false;
    const own = agency, current = ++generation;
    accountReady = false; actionButtons.length = 0; controls();
    if (!keepDelivery) clearSecret(); byId('referral-accounts').replaceChildren(); byId('referral-more-accounts').hidden = true;
    let value;
    try { value = await request('/agencies/' + own.id + '/accounts?limit=25' + (after ? '&after=' + after : '')); }
    catch (e) { if (active && current === generation && agency === own) throw e; return false; }
    if (!active || current !== generation || agency !== own) return false;
    accountReady = true;
    for (const item of value.items) {
      const article = node('article', ''); article.append(node('strong', item.login), node('p', (item.enabled ? '启用' : '停用') + ' · ' + (item.activated ? '已激活' : '待激活') + ' · 版本 ' + item.credential_revision));
      for (const operation of ['reset', item.enabled ? 'disable' : 'enable']) {
        const button = node('button', operation === 'reset' ? '重置' : operation === 'disable' ? '停用' : '启用');
        actionButtons.push(button); button.addEventListener('click', () => { if (!active || writing || uncertain || !accountReady || agency !== own) return; action = { operation, item, agency: own }; clearSecret(); byId('referral-command').reset(); byId('referral-action-title').textContent = button.textContent + ' · ' + own.name + ' · ' + item.login; byId('referral-recipient-label').hidden = operation !== 'reset'; byId('referral-command').elements.recipient_proof.required = operation === 'reset'; byId('referral-action').showModal(); }); article.append(button);
      }
      byId('referral-accounts').append(article);
    }
    if (!value.items.length) byId('referral-accounts').append(node('p', '此代理尚无门户账号。'));
    accountCursor = value.next; byId('referral-more-accounts').hidden = !accountCursor;
    controls(); return true;
  }
  async function agencies(after = '') {
    if (!active || writing || window.referralOverview?.busy()) return;
    const current = ++directoryGeneration;
    accountReady = false; agency = null; generation++; resetDraft(); clearSecret(); controls(); window.referralOverview?.select(null);
    byId('referral-account-panel').hidden = true;
    let value;
    try { value = await request('/agencies?limit=25' + (after ? '&after=' + after : '')); }
    catch (e) { if (active && current === directoryGeneration) throw e; return; }
    if (!active || current !== directoryGeneration || writing) return;
    byId('referral-agencies').replaceChildren(); agencyButtons.length = 0;
    for (const item of value.items) {
      const button = node('button', item.name + (item.enabled ? '' : '（已暂停）'));
      agencyButtons.push(button);
      button.addEventListener('click', async () => {
        if (!active || writing || window.referralOverview?.busy()) return;
        directoryGeneration++; agency = item; resetDraft(); clearSecret(); accountReady = false; controls();
        window.referralOverview?.select(item);
        byId('referral-agency-name').textContent = item.name + ' · 门户账号'; byId('referral-account-panel').hidden = false;
        status.textContent = '正在核验账号管理权限…';
        try { if (await accounts()) status.textContent = '门户账号已加载；客户、分成和已发布月报请看下方经营概览。'; } catch (e) { if (active && agency === item) status.textContent = e.message; }
      }); byId('referral-agencies').append(button);
    }
    agencyCursor = value.next; byId('referral-more-agencies').hidden = !agencyCursor;
    status.textContent = value.items.length ? '请选择代理查看关联客户、分成与月报。' : '当前没有已授权的代理，请从“新建代理与首次授权”开始。';
    controls();
  }
  byId('referral-create').addEventListener('submit', async event => {
    event.preventDefault(); if (!active || !agency?.enabled || !accountReady || uncertain || writing) return; const own = agency, form = event.target;
    const body = Object.fromEntries(new FormData(form)); body.expected_agency_revision = own.revision;
    writing = true; controls();
    try { const value = await request('/agencies/' + own.id + '/accounts', body); if (!active || agency !== own) return; form.reset(); delivery(value); status.textContent = own.name + '：门户账号已开通，尚未授予任何财务查看权限。'; try { await accounts('', true); } catch { status.textContent = own.name + '：账号已开通；列表刷新失败。请先妥善交付本次激活材料，再刷新列表。'; } } catch (e) { if (active && agency === own) status.textContent = e.message; } finally { writing = false; controls(); }
  });
  byId('referral-command').addEventListener('submit', async event => {
    event.preventDefault(); if (!active || !action || action.agency !== agency || !accountReady || uncertain || writing) return; const own = action, form = event.target;
    const body = { reason: form.elements.reason.value, expected_credential_revision: own.item.credential_revision };
    if (own.operation === 'reset') { body.recipient_proof = form.elements.recipient_proof.value; body.expected_agency_revision = own.agency.revision; }
    writing = true; controls();
    try { const value = await request('/accounts/' + own.item.id + '/' + own.operation, body); if (!active || agency !== own.agency) return; form.reset(); byId('referral-action').close(); action = null; if (own.operation === 'reset') delivery(value); status.textContent = own.agency.name + '：操作完成；旧会话不会因重新启用而恢复。'; try { await accounts('', true); } catch { status.textContent = own.agency.name + '：操作已完成；列表刷新失败，请先处理本次交付，再刷新。'; } } catch (e) { if (active && agency === own.agency) status.textContent = e.message; } finally { writing = false; controls(); }
  });
  byId('referral-cancel').addEventListener('click', () => { if (!writing) { byId('referral-action').close(); action = null; } });
  byId('referral-action').addEventListener('cancel', event => { if (writing) event.preventDefault(); else action = null; });
  byId('referral-clear').addEventListener('click', clearSecret);
  byId('referral-more-agencies').addEventListener('click', () => agencies(agencyCursor).catch(e => { if (active) status.textContent = e.message; }));
  byId('referral-more-accounts').addEventListener('click', () => { if (!writing && active) return accounts(accountCursor).catch(e => { if (active) status.textContent = e.message; }); });
  window.addEventListener('pagehide', () => { active = false; generation++; directoryGeneration++; accountReady = false; clearSecret(); resetDraft(); byId('referral-accounts').replaceChildren(); byId('referral-agencies').replaceChildren(); controls(); });
  window.addEventListener('pageshow', event => { if (event.persisted) window.location.reload(); });
  controls();
  agencies().catch(e => { if (active) status.textContent = e.message; });
})();
