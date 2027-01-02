// Read-only preflight for the optional 8204 overlay. No compose up, daemon
// credentials, deployment env files, or persistent secret generation.
import {randomBytes} from 'node:crypto';
import {spawnSync} from 'node:child_process';
import {existsSync} from 'node:fs';
import {resolve} from 'node:path';
import assert from 'node:assert/strict';

const overlay=resolve('docker-compose.8204-simulation.yml');
const test=resolve(process.argv[2]||'');
assert.ok(process.argv[2]&&existsSync(test),'provide an isolated Linux monitor test binary');
const actor='support';
const grant={Actor:actor,Customer:'demo-8204',Version:1,Expires:Math.floor(Date.now()/1000)+3600,
  Actions:['view','case','manage','create','query','export']};
const system=Object.fromEntries(Object.entries(process.env).filter(([k])=>/^(PATH|PATHEXT|SystemRoot|USERPROFILE|HOME|HOMEDRIVE|HOMEPATH|LOCALAPPDATA|APPDATA|TMP|TEMP|ProgramFiles|ProgramData|ComSpec)$/i.test(k)));
const env={...system,COMPOSE_DISABLE_ENV_FILE:'1',LOCAL_8204_SD_SECRET:randomBytes(32).toString('hex'),
  LOCAL_8204_SD_ID_SECRET:randomBytes(32).toString('hex'),LOCAL_8204_SD_GRANTS:JSON.stringify([grant])};
const image='public.ecr.aws/docker/library/golang:1.26.11-alpine3.23';
const args=['compose','-p','isolated-8204-check','-f','-','-f',overlay,'config','--format','json'];
const render=values=>spawnSync('docker',args,{env:values,windowsHide:true,encoding:'utf8',
  input:JSON.stringify({services:{monitor:{image,network_mode:'none',read_only:true}}})});
for(const key of ['LOCAL_8204_SD_SECRET','LOCAL_8204_SD_ID_SECRET','LOCAL_8204_SD_GRANTS']){
  assert.notEqual(render({...env,[key]:''}).status,0,'missing configuration must fail');
}
const result=render(env);
assert.equal(result.status,0,'compose config failed');
const {services}=JSON.parse(result.stdout);
assert.deepEqual(Object.keys(services),['monitor']);
const cfg=services.monitor.environment;
assert.ok(Object.keys(cfg).every(k=>/^MONITOR_(SEEDANCE_|ALERT_CENTER_|ALERTS_DISABLED$|TOKEN_METER_EMAIL_ENABLED$)/.test(k)));
assert.equal(services.monitor.network_mode,'none');
assert.equal(services.monitor.read_only,true);
// Cross-check the versioned Compose chain without a deployment env file.
// Only the disconnected fixture below is executable. No DSN is passed to it.
const base=['-f',resolve('docker-compose.local-acceptance.yml'),'-f',resolve('docker-compose.local-production-readonly.yml')];
const dummy={...env,MONITOR_ACCEPTANCE_IMAGE:image,MONITOR_ACCEPTANCE_ADMIN_PORT:'8204',
  NEWAPI_LOG_DSN:'disabled-in-render-only',MONITOR_UPSTREAM_CREDENTIAL_SECRET:randomBytes(32).toString('hex')};
function acceptance(files){
  const args=['compose','-p','isolated-8204-check',...base,...files,'config','--format','json'];
  const res=spawnSync('docker',args,{env:dummy,windowsHide:true,encoding:'utf8'});
  assert.equal(res.status,0,'offline acceptance chain did not render');
  return JSON.parse(res.stdout).services.monitor;
}
const current=acceptance([]),candidate=acceptance(['-f',overlay]);
const {environment:oldEnv,...oldService}=current;
const {environment:nextEnv,...nextService}=candidate;
assert.ok(JSON.stringify(oldService)===JSON.stringify(nextService),'unrelated service changes');
for(const [k,v] of Object.entries({...oldEnv,...cfg}))assert.ok(nextEnv[k]===v,'unexpected '+k);
assert.equal(nextEnv.MONITOR_LOCAL_AUTH_BYPASS,'false');
assert.equal(nextEnv.MONITOR_LOCAL_SNAPSHOT_ONLY,'false');
assert.ok(nextEnv.MONITOR_LOGCHAIN_ON_DEMAND_ONLY!=='true');
console.log('PASS isolated Compose merge, unchanged ports, mounts, source and authentication');
// Pass the rendered configuration over stdin to a disposable test fixture.
// Never include secret values in docker arguments, inspect or log files.
const run=spawnSync('docker',['run','--rm','-i','--pull=never','--network=none','--read-only','--log-driver=none',
  '--memory=512m','--memory-swap=512m','--cap-drop=ALL','--security-opt=no-new-privileges',
  '--tmpfs','/tmp:rw,nosuid,noexec,nodev,size=256m','--mount','type=bind,source='+test+',target=/test,readonly',
  '-e','ZONEINFO=/usr/local/go/lib/time/zoneinfo.zip','-e','GIN_MODE=release','-e','MONITOR_TEST_8204_SIMULATION=1',image,'/test','-test.run','^TestWorkbenchNavigationAndAuthorization$/^8204Simulation$','-test.v','-test.timeout=2m'],
  {windowsHide:true,encoding:'utf8',input:JSON.stringify(cfg)});
const output=(run.stdout||'')+(run.stderr||'');
for(const value of [env.LOCAL_8204_SD_SECRET,env.LOCAL_8204_SD_ID_SECRET,env.LOCAL_8204_SD_GRANTS]){
  assert.ok(!output.includes(value),'unexpected material in test output');
}
console.log(output);
assert.equal(run.status,0);
assert.match(output,/--- PASS: TestWorkbenchNavigationAndAuthorization\/8204Simulation /);
console.log('PASS isolated override, required inputs, no deployment');
