import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import { readFileSync } from 'node:fs';

const page = readFileSync(new URL('../../monitor/page.html', import.meta.url), 'utf8');

test('paused finance hides the tab and moves the internal-account editor to channel management', () => {
  const start = page.indexOf('function monitorFinanceReportDisabled(');
  const end = page.indexOf('function schedule(', start);
  assert.ok(start >= 0 && end > start);
  const tabs = [{ hidden: false, style: {} }, { hidden: false, style: {} }];
  const slot = { hidden: true, children: [], appendChild(node) { node.parentNode = slot; this.children.push(node); } };
  const config = { parentNode: { id: 'tab-finance' } };
  let mounted = 0;
  const window = { financeInternalAccountsMount: () => { mounted += 1; } };
  const context = vm.createContext({
    window,
    document: {
      querySelectorAll(selector) { assert.equal(selector, '.tabs .tab[data-tab="finance"]'); return tabs; },
      getElementById(id) { return id === 'finInternalConfig' ? config : id === 'cmInternalAccountsSlot' ? slot : null; },
    },
  });
  vm.runInContext(page.slice(start, end), context);
  vm.runInContext('monitorFinanceReportDisabled(); monitorFinanceReportDisabled();', context);
  assert.equal(window.MONITOR_FINANCE_REPORT_DISABLED, true);
  assert.ok(tabs.every((tab) => tab.hidden && tab.style.display === 'none'));
  assert.equal(slot.hidden, false);
  assert.equal(slot.children.length, 1, 'editor node is moved once, never duplicated');
  assert.equal(config.parentNode, slot);
  assert.equal(mounted, 2);
});

test('paused finance wiring: /me feature flag, hash fallback and shared routes', () => {
  assert.match(page, /d\.features&&d\.features\.finance_report===false/);
  assert.match(page, /tab==='finance'&&window\.MONITOR_FINANCE_REPORT_DISABLED/);
  assert.match(page, /id="cmInternalAccountsSlot"/);
  const js = readFileSync(new URL('../../monitor/finance.js', import.meta.url), 'utf8');
  assert.match(js, /window\.financeInternalAccountsMount = mountInternalAccounts/);
  assert.match(js, /if \(!state\.inited\) return;/);
  assert.equal((js.match(/'\/finance\/internal-accounts'/g) || []).length, 2);
});
