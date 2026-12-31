import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
const read=n=>fs.readFileSync(new URL('../../monitor/'+n,import.meta.url),'utf8');
test('Four business areas share their own local API and legacy settings remain reachable',()=>{
 const js=read('alert_center.js');
 const zones=vm.runInNewContext(js.match(/const zones=(.*);/)[1]);
 assert.equal(zones.length,4);
 assert.deepEqual(Array.from(zones,z=>z[2]),['troubleshoot','maintenance','governance','token']);
 assert.doesNotMatch(js,/button\('通知设置'|name="Scope"|name="Receiver"/);
 assert.match(js,/requested==='notify'/);
 assert.match(js,/type="number"/);
 assert.deepEqual(Array.from(zones[1][1]),['stability','spend','balance']);
 assert.match(js,/href="\/alert#center"/);assert.doesNotMatch(js,/smtp\/sync|alert\/config/);
 assert.match(read('page.html'),/logchain\|alerts\|alert-center\|seedance/);
 assert.match(read('logchain.js'),/monitorNavigate\('alerts'\)/)
});
test('The rejection note follows the legacy tab when the center is toggled',()=>{
 const src=read('logchain.js');
 const fn=src.slice(src.indexOf('function lcPreRouteNote('),src.indexOf('function renderBlindSpots('));
 const document={body:{dataset:{center:'off'}}};
 const label=vm.runInNewContext('('+fn.trim()+')',{document});
 const note='问题预警核对。请看「问题预警」。';
 assert.equal(label(note),note);
 document.body.dataset.center='on';
 assert.equal(label(note),'前置错误核对。请看「前置错误」。');
});
