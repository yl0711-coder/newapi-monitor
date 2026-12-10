// 空列表使用本次窗口的报告。采集任务的全局状态在详情中单独核对。

import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import {readFileSync} from 'node:fs';
import {at, access, health, detectionHealth, notifyHealth, report} from '../token-anomaly-fixture.mjs';

const source = readFileSync(new URL('../../monitor/token_anomaly.js', import.meta.url), 'utf8');

function harness() {
  const elements = new Map();
  const requests = [];
  const location = {href: ''};
  const element = id => {
    if (!elements.has(id)) {
      const listeners = {};
      elements.set(id, {
        id, value: '', checked: false, disabled: false, hidden: false, open: false,
        innerHTML: '', textContent: '', attrs: {}, listeners,
        setAttribute(k, v) {this.attrs[k] = v;},
        addEventListener(k, f) {listeners[k] = f;},
        focus() {}, showModal() {this.open = true;}, close() {this.open = false;},
      });
    }
    return elements.get(id);
  };
  const context = vm.createContext({
    window: {logChainOpen: () => {}},
    document: {getElementById: element, querySelectorAll: () => []},
    location, URLSearchParams, AbortController, URL, setTimeout,
    crypto: {randomUUID: () => 'id'},
    fetch: (url, options) => new Promise((resolve, reject) => requests.push({url, options, resolve, reject})),
  });
  const end = source.lastIndexOf('})();');
  vm.runInContext(
    source.slice(0, end) + '\nglobalThis.testing={state,load,emptyReason};\n' + source.slice(end),
    context,
  );
  const h = {...context.testing, element, requests};
  h.init = () => {};
  h.state.active = true;
  h.state.query = {from: at - 86400, to: at + 3600, status: 'candidate'};
  element('taDimension').value = 'channel_id';
  return h;
}

const response = (v, status = 200) => ({ok: status === 200, status, json: async () => v});

// 按 load() 内 paths 的顺序解析：report, facts, detection, notify, access。
function settle(h, {reportValue = report(), facts = health, detection = detectionHealth} = {}) {
  const values = [reportValue, facts, detection, notifyHealth, access];
  for (const [i, v] of values.entries()) h.requests[i].resolve(response(v));
}

test('历史修补分页时展示已封完整窗口和待扫终点', async () => {
  const h = harness();
  const p = h.load();
  const from = 1796631300;
  const task = {task: 'repair', status: 'success', coverage_from: from, window_from: from, window_to: from+300,
    cursor_at: from+30, sweep_complete_through: from, sweep_to: from+3300};
  settle(h, {facts: {...health, tasks: [task]}});
  await p;
  const view = h.element('taFactsHealth').innerHTML;
  assert.match(view, /修补游标 [^<]*16:15:30/);
  assert.match(view, /完整扫描至 [^，]*16:15:00，待扫至 [^<]*17:10:00/);
});

test('长停的历史修补缺口显示起止时间和专项回补，仍可区分延迟封口', async () => {
  const h = harness();
  const pending = h.load();
  const g = {from: 1796631300, to: 1796631600};
  const r = emptyReport({source_complete: true, gaps: ['historical_repair_gap'], repair_gaps: [g]});
  r.latest_progress = {sample_count: 0, states: {}};
  settle(h, {reportValue: r, facts: {...health, enabled: true, source_available: true, tasks: [{task: 'repair', status: 'success'}], last_repair_gap: g},
    detection: {...detectionHealth, enabled: true, policy_configured: true}});
  await pending;
  assert.match(h.element('taWindowGaps').textContent, /历史修补未覆盖.*16:15:00.*16:20:00.*需专项回补/);
  assert.match(h.element('taFactsHealth').innerHTML, /最近一段历史修补未覆盖.*16:15:00.*16:20:00.*需专项回补/);
});

// 空结果：analysis.breakdown 与 items 均为空，summary 计数归零。
function emptyReport(summary = {}) {
  const r = report();
  r.items = [];
  r.analysis.breakdown = [];
  r.summary = {...r.summary, observed_results: 0, candidate_requests: 0, amounts: {}, gaps: [], ...summary};
  return r;
}

test('窗口外的故障和健康读取失败不改变已封口历史窗口', async () => {
  for(const unavailable of [false,true]){
    const h=harness(),p=h.load(),r=emptyReport({source_complete:true,unprocessed_requests:0});
    r.latest_progress={sample_count:4,states:{candidate:0,not_hit:4,insufficient:0,pending:0}};
    r.analysis.status_counts={candidate:0};r.summary.matched_results=0;
    const failure={task:'live',status:'failed',last_failure_at:at+300,last_success_at:at+60,last_failure_reason:'source_connection_timeout'};
    if(unavailable){
      h.requests[0].resolve(response(r));h.requests[1].reject(Error('offline'));
      h.requests[2].reject(Error('offline'));h.requests[3].resolve(response(notifyHealth));h.requests[4].resolve(response(access));
    }else settle(h,{reportValue:r,facts:{...health,enabled:true,source_available:false,tasks:[failure]}});
    await p;
    assert.equal(h.element('taVisibleStatus').textContent,'已采 4 笔，待首判 0 笔');
    assert.equal(h.element('taMatches').textContent,'当前筛选匹配 0 笔');
    assert.match(h.element('taCoverage').textContent,/采集及首判已完成/);
    assert.equal(h.emptyReason(),'当前筛选没有匹配记录。');
    assert.match(h.element('taFactsHealth').innerHTML,unavailable?/状态查询失败/:/最近成功.*最近失败.*获取来源连接超时/);
  }
});

test('待首判、封口进度和筛选匹配数分别取自所选时段', async () => {
  const h=harness(),p=h.load(),r=emptyReport({source_complete:false});
  r.latest_progress={sample_count:4785,states:{pending:4785,candidate:0}};
  r.range.from=at-600;r.range.to=at+300;r.source_complete_through=at;
  settle(h,{reportValue:r,facts:{...health,enabled:true,source_available:true}});await p;
  assert.equal(h.element('taVisibleStatus').textContent,'已采 4,785 笔，全部待首判');
  assert.match(h.element('taCoverage').textContent,/仍在补采，已封口至/);
  assert.match(h.element('taCandidateCount').textContent,/异常候选 0 笔/);
});

test('整窗计数缺失时保留未知，采集、检测停用及规则缺口仍可核查', async () => {
  for(const s of [
    {source_complete:false,coverage:/采集未启用/},
    {source_complete:true,unprocessed_requests:1,coverage:/检测未启用/},
    {source_complete:true,unprocessed_requests:0,gaps:['reference_changes_pending'],coverage:/判断覆盖待核/},
    {source_complete:null,coverage:/覆盖待核/},
  ]){
    const h=harness(),p=h.load();
    settle(h,{reportValue:emptyReport(s),facts:{...health,enabled:false},detection:{...detectionHealth,enabled:false}});await p;
    assert.match(h.element('taVisibleStatus').textContent,/已采笔数待核/);
    assert.match(h.element('taCoverage').textContent,s.coverage);
    assert.match(h.element('taDetectionHealth').innerHTML,/检测未启用/);
  }
});

test('wholly or partly expired observation windows identify retained records, even with an incomplete source', async()=>{
  for(const [to,expected] of [[at,/该时段已超出/],[at+60,/所选时段部分超出/]]){
    const h=harness(),p=h.load(),r=emptyReport({source_complete:false,ordinary_retained_from:at,
      gaps:['detection_pending_or_stale','normal_fact_retention_limit']});
    r.range={...r.range,from:at-3600,to};r.latest_progress={sample_count:0,states:{pending:0,candidate:0}};
    settle(h,{reportValue:r,facts:{...health,enabled:true}});await p;
    const note=h.element('taCoverage').textContent;
    assert.match(note,expected);assert.match(note,/7 天保留期，仅展示仍保留的记录/);assert.doesNotMatch(note,/仍在补采/);
    assert.match(h.element('taVisibleStatus').textContent,/现存 0 笔/);assert.match(h.emptyReason(),/留存记录/);
  }
});

test('金额汇总截断和已判断的证据不足不会把完整窗口误报成补采',async()=>{
  const h=harness(),p=h.load(),r=emptyReport({source_complete:true,truncated:true,unprocessed_requests:0,insufficient_requests:5001});
  r.latest_progress={sample_count:5001,states:{pending:0,insufficient:5001,candidate:0}};
  settle(h,{reportValue:r});await p;
  assert.match(h.element('taCoverage').textContent,/采集及首判已完成/);
  assert.match(h.element('taSummary').innerHTML,/超出本次汇总预算/);
  assert.match(h.element('taAmounts').innerHTML,/金额汇总尚未计算/);
  assert.match(h.element('taBreakdown').innerHTML,/分组汇总尚未计算/);
});
