// Runs both production read-only scripts with simulated ssh, nc, lsof, go and
// docker commands. Nothing here can reach a network.
import assert from 'node:assert/strict';
import {spawn, spawnSync} from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import {fileURLToPath} from 'node:url';

const dev = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const entry = path.join(dev, 'ai-production-readonly-access.sh'), runner = path.join(dev, 'run-local-production-readonly.sh');
const skip = ['zsh', 'python3'].some(c => spawnSync(c, ['-c', '']).error) ? 'needs zsh and python3' : false;
const secret = 'synthetic-db-password';

const commands = {
  // "alive" stands for the running master process, "socket" for its file.
  ssh: `#!/bin/sh
S="$FAKE_STATE"
case " $* " in
  *" -O check "*) [ -f "$S/alive" ];;
  *" -O exit "*) echo close >> "$S/log"; rm -f "$S/alive";;
  *" -M "*)
    echo open >> "$S/log"
    [ "$FAKE_OPEN" = fail ] && exit 255
    [ "$FAKE_OPEN" = slow ] && { touch "$S/opening"; sleep 1; }
    python3 -c 'import socket,sys; socket.socket(socket.AF_UNIX).bind(sys.argv[1])' "$MONITOR_PROD_READONLY_CONTROL_SOCKET"
    touch "$S/alive"
    [ "$FAKE_OPEN" = unreachable ] && touch "$S/unreachable"
    exit 0;;
  *"docker inspect"*)
    echo resolve >> "$S/log"
    [ "$FAKE_RESOLVE" = fail ] && exit 1
    echo "NEWAPI_LOG_DSN=monitor_ro:${secret}@tcp(db.invalid:3306)/nexusapi";;
  *) echo "unexpected ssh $*" >> "$S/log"; exit 99;;
esac
`,
  nc: '#!/bin/sh\n[ -f "$FAKE_STATE/alive" ] && [ ! -f "$FAKE_STATE/unreachable" ]\n',
  lsof: '#!/bin/sh\n[ -f "$FAKE_STATE/occupied" ]\n',
  go: `#!/bin/sh
echo compile >> "$FAKE_STATE/log"
[ "$FAKE_COMPILE" = fail ] && exit 1
[ "$1" = build ] && [ "$2" = -o ] && [ "$4" = ./dev/readonly-inspect ] || exit 98
cat > "$3" <<'TOOL'
#!/bin/sh
echo "query $*" >> "$FAKE_STATE/log"
case "$NEWAPI_LOG_DSN" in monitor_ro:*) ;; *) exit 97;; esac
[ "$MONITOR_PROD_READONLY_DB_PORT" = 13399 ] || exit 96
case "$*" in
  "-channels 2147483647") [ "$FAKE_PROBE" != fail ];;
  *) [ "$FAKE_QUERY" = wait ] && { touch "$FAKE_STATE/querying"; sleep 1; }; [ "$FAKE_QUERY" != fail ] && echo result;;
esac
TOOL
chmod +x "$3"
`,
  docker: `#!/bin/sh
echo "docker $*" >> "$FAKE_STATE/log"
case "$*" in
  *"config --format json"*) echo '{"services":{"monitor":{"container_name":"c","ports":[{"target":8090,"published":"1"},{"target":8091,"published":"2"}]}},"volumes":{"monitor_local_data":{"name":"a"},"monitor_local_backup":{"name":"b"}}}';;
  *"up -d"*) exit 1;;
esac
`,
};

function fixture(t, {dsn, open = false} = {}) {
  const dir = fs.mkdtempSync('/tmp/rt-');  // Short: a socket path has a length limit.
  t.after(() => fs.rmSync(dir, {recursive: true, force: true}));
  const bin = path.join(dir, 'bin'), state = path.join(dir, 'state'), tmp = path.join(dir, 'tmp'), socket = path.join(dir, 's');
  for (const d of [bin, state, tmp]) fs.mkdirSync(d);
  for (const [name, body] of Object.entries(commands)) fs.writeFileSync(path.join(bin, name), body, {mode: 0o755});
  fs.writeFileSync(path.join(dir, 'key'), '');
  fs.writeFileSync(path.join(dir, 'db.env'), 'NEWAPI_LOG_DSN=' + (dsn ?? `monitor_ro:${secret}@tcp(host.docker.internal:13399)/nexusapi?parseTime=true`) + '\n');
  fs.writeFileSync(path.join(dir, 'release.env'), `SSH_IDENTITY_FILE=${dir}/key\nMONITOR_SSH_TARGET=nobody@ssh.invalid\n`);
  const env = {PATH: bin + ':' + process.env.PATH, HOME: dir, TMPDIR: tmp, FAKE_STATE: state, MONITOR_PROD_READONLY_ENV_FILE: path.join(dir, 'db.env'), NEXUS_RELEASE_ENV_FILE: path.join(dir, 'release.env'), MONITOR_PROD_READONLY_CONTROL_SOCKET: socket, MONITOR_PROD_READONLY_DB_PORT: '13399'};
  const mark = name => fs.writeFileSync(path.join(state, name), '');
  const staleSocket = () => spawnSync('python3', ['-c', 'import socket,sys; socket.socket(socket.AF_UNIX).bind(sys.argv[1])', socket]);
  if (open) { staleSocket(); mark('alive'); }
  const log = () => { try { return fs.readFileSync(path.join(state, 'log'), 'utf8').trim().split('\n'); } catch { return []; } };
  const check = (r, ok) => {
    const text = r.stdout + r.stderr;
    assert.equal(r.status === 0, ok, text);
    assert(!text.includes(secret), 'password shown');
    assert(!log().some(l => l.startsWith('unexpected')), log().join('\n'));
    assert.deepEqual(fs.readdirSync(tmp), [], 'compiled tool left behind');
    return text;
  };
  return {
    dir, state, mark, log, staleSocket,
    run: (args, ok, extra = {}, script = entry) => check(spawnSync(script, args, {env: {...env, ...extra}, encoding: 'utf8', timeout: 20000}), ok),
    interrupt: (args, waitFor, extra, group = false) => new Promise((resolve, reject) => {
      const child = spawn(entry, args, {env: {...env, ...extra}, detached: group});
      let stdout = '', stderr = '';
      child.stdout.on('data', d => stdout += d); child.stderr.on('data', d => stderr += d);
      const poll = setInterval(() => { if (fs.existsSync(path.join(state, waitFor))) { clearInterval(poll); group ? process.kill(-child.pid, 'SIGINT') : child.kill('SIGTERM'); } }, 20);
      child.on('close', status => { clearInterval(poll); try { resolve(check({status, stdout, stderr}, false)); } catch (e) { reject(e); } });
    }),
    alive: () => fs.existsSync(path.join(state, 'alive')), socketExists: () => fs.existsSync(socket),
  };
}
const id = 'request-id-00000001';

test('start keeps a new tunnel; a query on it does not close it; stop does', {skip}, t => {
  const f = fixture(t);
  f.run(['start'], true);
  assert(f.alive());
  assert.deepEqual(f.log().slice(0, 3), ['compile', 'resolve', 'open'], 'must compile before connecting');
  assert.match(f.run(['request', id], true), /result/);
  assert(f.alive());
  assert.equal(f.log().filter(l => l === 'open').length, 1);
  f.run(['stop'], true);
  assert(!f.alive() && !f.socketExists());
});
test('a query closes only the tunnel it opened', {skip}, t => {
  const fresh = fixture(t);
  fresh.run(['channel', '7'], true);
  assert(!fresh.alive() && !fresh.socketExists());
  assert.equal(fresh.log().at(-1), 'close');
  const open = fixture(t, {open: true});
  open.run(['channel', '7'], true); open.run(['probe'], true);
  assert(open.alive() && !open.log().includes('close') && !open.log().includes('open'));
});
test('all five lookups pass their own arguments', {skip}, t => {
  const f = fixture(t, {open: true});
  for (const [args, sent] of [
    [['channel', '7,8'], '-channels 7,8'], [['request', id], '-requests ' + id],
    [['usage', '7', '3600', '7200'], '-usage-users 7 -usage-from 3600 -usage-to 7200'],
    [['raw-user', '7', '3600'], '-raw-page-user 7 -raw-page-hour 3600'],
    [['raw-email', 'a@example.com', '3600'], '-raw-page-email a@example.com -raw-page-hour 3600'],
    [['finance-credit', '3600', '7200'], '-finance-credit-from 3600 -finance-credit-to 7200'],
  ]) { f.run(args, true); assert.equal(f.log().at(-1), 'query ' + sent); }
  const before = f.log().length;
  for (const args of [['channel'], ['usage', '7'], ['sql', 'SELECT 1'], ['start', 'x']]) f.run(args, false);
  assert.equal(f.log().length, before, 'wrong usage must not start anything');
});
for (const [name, args, extra] of [
  ['start: probe', ['start'], {FAKE_PROBE: 'fail'}],
  ['probe', ['probe'], {FAKE_PROBE: 'fail'}],
  ['query', ['channel', '7'], {FAKE_QUERY: 'fail'}],
]) test(name + ' fails: a new tunnel is closed, an existing one stays', {skip}, t => {
  const fresh = fixture(t);
  fresh.run(args, false, extra);
  assert(fresh.log().includes('open') && !fresh.alive() && !fresh.socketExists());
  const open = fixture(t, {open: true});
  open.run(args, false, extra);
  assert(open.alive() && open.socketExists() && !open.log().includes('close'));
});
test('a tool that does not compile connects to nothing', {skip}, t => {
  for (const args of [['start'], ['probe'], ['request', id]]) {
    const f = fixture(t);
    assert.match(f.run(args, false, {FAKE_COMPILE: 'fail'}), /does not compile; nothing was connected/);
    assert.deepEqual(f.log(), ['compile']);
  }
  const open = fixture(t, {open: true});
  open.run(['start'], false, {FAKE_COMPILE: 'fail'});
  assert(open.alive());
});
test('failures while opening leave no tunnel behind', {skip}, t => {
  const refused = fixture(t);
  assert.match(refused.run(['start'], false, {FAKE_OPEN: 'fail'}), /could not be opened/);
  assert(!refused.log().includes('close') && !refused.alive());
  const unreachable = fixture(t);
  unreachable.run(['start'], false, {FAKE_OPEN: 'unreachable'});
  assert(!unreachable.alive() && !unreachable.socketExists());
  const unresolved = fixture(t);
  unresolved.run(['start'], false, {FAKE_RESOLVE: 'fail'});
  assert(!unresolved.log().includes('open'));
});
test('a port or tunnel of somebody else is left alone', {skip}, t => {
  const port = fixture(t);
  port.mark('occupied');
  assert.match(port.run(['start'], false), /already occupied/);
  assert.deepEqual(port.log(), ['compile']);
  const broken = fixture(t, {open: true});
  broken.mark('unreachable');
  assert.match(broken.run(['start'], false), /left untouched/);
  assert(broken.alive() && broken.socketExists() && !broken.log().includes('close'));
  const stale = fixture(t);
  stale.staleSocket();
  stale.run(['start'], true);
  assert(stale.alive());
});
for (const group of [false, true]) test('interrupting closes only an own tunnel: ' + (group ? 'Ctrl-C' : 'SIGTERM'), {skip}, async t => {
  const query = {FAKE_QUERY: 'wait'};
  const fresh = fixture(t);
  await fresh.interrupt(['channel', '7'], 'querying', query, group);
  assert(!fresh.alive() && !fresh.socketExists());
  const open = fixture(t, {open: true});
  await open.interrupt(['channel', '7'], 'querying', query, group);
  assert(open.alive() && !open.log().includes('close'));
  const opening = fixture(t);
  await opening.interrupt(['start'], 'opening', {FAKE_OPEN: 'slow'}, group);
  assert(!opening.alive() && !opening.socketExists(), 'interrupted while opening');
});
test('a failed local Monitor start follows the same rule', {skip: skip || (spawnSync('jq', ['--version']).error ? 'needs jq' : false)}, t => {
  const extra = {MONITOR_PROD_READONLY_IMAGE: 'x@sha256:0', MONITOR_ACCEPTANCE_VOLUME: 'a', MONITOR_ACCEPTANCE_BACKUP_VOLUME: 'b'};
  const fresh = fixture(t);
  fresh.run(['up'], false, extra, runner);
  assert(fresh.log().includes('open') && !fresh.alive());
  assert(fresh.log().some(l => /stop -t 40 monitor/.test(l)));
  const open = fixture(t, {open: true});
  open.run(['up'], false, extra, runner);
  assert(open.alive() && !open.log().includes('close'));
});
test('other accounts, addresses and databases stop before anything runs', {skip}, t => {
  for (const dsn of [`root:${secret}@tcp(host.docker.internal:13399)/nexusapi`, `monitor_ro:${secret}@tcp(db.invalid:3306)/nexusapi`, `monitor_ro:${secret}@tcp(host.docker.internal:3306)/nexusapi`, `monitor_ro:${secret}@tcp(host.docker.internal:13399)/mysql`, '']) {
    const f = fixture(t, {dsn});
    f.run(['start'], false);
    assert.deepEqual(f.log(), [], dsn);
  }
});
