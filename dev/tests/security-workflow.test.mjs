import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const workflow = readFileSync(new URL('../../.github/workflows/ci.yml', import.meta.url), 'utf8').replace(/\r\n/g, '\n');
const job = name => workflow.split(`\n  ${name}:\n`)[1]?.split(/^  [\w-]+:/m)[0] ?? '';

test('all release artifacts wait for secret, test and image gates', () => {
  for (const name of ['build-push', 'build-nginx-ops-tools']) {
    const body = job(name);
    assert.match(body, /needs: \[reuse, test, race-monitor, race-monthly, secrets, image-security\]/);
    const gate = body.match(/if: >-\n([\s\S]*?)\n    [a-z]/)?.[1].replace(/\s+/g, ' ') ?? '';
    // Never publish from a pull request; secrets, image scan and the reuse check must always succeed.
    for (const required of ["github.event_name != 'pull_request'", '!cancelled()', "needs.reuse.result == 'success'",
      "needs.secrets.result == 'success'", "needs.image-security.result == 'success'"]) assert.ok(gate.includes(required), `${name}: ${required}`);
    // Tests may only be absent when reuse proved this exact commit passed them; otherwise all three must succeed.
    assert.ok(gate.includes("(needs.reuse.outputs.tested == 'true' || (needs.test.result == 'success' && needs.race-monitor.result == 'success' && needs.race-monthly.result == 'success'))"), name);
    assert.doesNotMatch(gate, /always\(\)/);
  }
  // Reuse only for tags, only for a successful pull-request run of the same commit,
  // and only when main is an ancestor (the tested merge result is this commit).
  const reuse = job('reuse');
  assert.match(reuse, /if \[ "\$GITHUB_REF_TYPE" != tag \]; then\n\s+reason=/);
  assert.match(reuse, /head_sha=\$GITHUB_SHA&event=pull_request&status=success/);
  assert.match(reuse, /git merge-base --is-ancestor origin\/main "\$GITHUB_SHA"/);
  assert.match(reuse, /tested=false\n/);
  for (const name of ['test', 'race-monitor', 'race-monthly']) {
    assert.match(job(name), /needs: \[reuse\]\n    if: needs\.reuse\.outputs\.tested != 'true'/, name);
  }
  // Secret and image scans never depend on the reuse decision.
  assert.doesNotMatch(job('secrets'), /reuse/);
  assert.doesNotMatch(job('image-security'), /needs\.reuse/);
  assert.match(job('secrets'), /fetch-depth: 0/);
  assert.match(job('secrets'), /--redact=100.*--ignore-gitleaks-allow.*--log-opts="--all"/);
  assert.match(job('secrets'), /check-secret-policy\.mjs/);
  assert.match(job('test'), /check-dependency-policy\.mjs/);
  assert.match(job('test'), /test_ecs_cutover_preflight\.py/);
  assert.ok(job('test').includes("-p 'test_ecs_task*.py'"));
  assert.ok(job('test').includes("-p 'test_ecs_acceptance*.py'"));
});

test('manual verification cannot reuse or publish, while existing callers keep their defaults', () => {
  assert.match(workflow, /workflow_dispatch:\s+inputs:\s+verify_only:\s+description:[^\n]*\s+type: boolean\s+default: false/);
  const guard = "github.event_name != 'pull_request' && !inputs.verify_only";
  assert.equal(job('image-security').split('if: ' + guard).length - 1, 2);
  for (const name of ['build-push', 'build-nginx-ops-tools']) {
    assert.ok(job(name).includes(guard + ' && !cancelled() &&'), name);
  }
  const reuse = job('reuse');
  for (const predicate of ['[ "$VERIFY_ONLY" = true ]', '.base.ref == "main"', '.base.sha == $base',
    '.head.sha == $sha', '.head_repository.id | tostring', 'git diff --quiet origin/main',
    'git merge-base --is-ancestor origin/main', '(.pull_requests | length) == 1']) {
    assert.ok(reuse.includes(predicate), predicate);
  }
});

test('image scanner blocks unfixed high/critical findings before artifact upload; PR builds are scanned', () => {
  const scan = job('image-security');
  assert.match(scan, /load: true\s+push: false/);
  assert.match(scan, /severity: HIGH,CRITICAL\s+ignore-unfixed: false\s+exit-code: '1'/);
  assert.match(scan, /severity: UNKNOWN,LOW,MEDIUM/);
  assert.ok(scan.indexOf('Block high and critical') < scan.indexOf('actions/upload-artifact'));
  assert.ok(scan.indexOf("if: github.event_name != 'pull_request'") > scan.indexOf('Report remaining'));
  assert.doesNotMatch(scan, /packages: write|continue-on-error|docker push/);
  assert.equal((scan.match(/uses: aquasecurity\/trivy-action@[a-f0-9]{40}/g) ?? []).length, 2);
  for (const image of ['newapi-monitor', 'newapi-monitor-nginxcollector',
    'newapi-monitor-ecslogagent', 'newapi-monitor-nginxcollector-ecs', 'newapi-monitor-financeportal']) {
    assert.ok(scan.includes(`image: ${image}\n`));
    assert.match(job('build-push'), new RegExp(`image: \\[.*\\b${image}[,\\]]`));
  }
  assert.match(scan, /image: newapi-monitor-financeportal\s+dockerfile: Dockerfile\s+target: financeportal\n/);
  assert.match(scan, /target: \$\{\{ matrix\.target \}\}/);
});

test('publisher loads the scanned artifact and cannot rebuild or push unrelated tags', () => {
  const publish = job('build-push');
  assert.match(publish, /actions\/download-artifact/);
  assert.match(publish, /docker load -i/);
  assert.match(publish, /docker tag "monitor-security:\$IMAGE_NAME" "\$tag"/);
  assert.match(publish, /docker push "\$tag"/);
  assert.doesNotMatch(publish, /docker\/build-push-action|docker build|--all-tags/);
});

test('all production images use the same patched Go build version as CI', () => {
  const patchedVersion = '1.26.12';
  const read = file => readFileSync(new URL(`../../${file}`, import.meta.url), 'utf8');
  assert.equal(read('go.mod').match(/^go (\S+)$/m)?.[1], patchedVersion);
  const ciVersions = [...workflow.matchAll(/go-version:\s*'([^']+)'/g)];
  assert.ok(ciVersions.length > 0, 'CI must retain explicit toolchain pins');
  for (const [, version] of ciVersions) assert.equal(version, patchedVersion);
  for (const file of ['Dockerfile', 'cmd/nginxcollector/Dockerfile',
    'cmd/ecslogagent/Dockerfile', 'cmd/nginxcollector/Dockerfile.ecs-isolated', 'cmd/ecssynthetic/Dockerfile']) {
    const dockerfile = read(file);
    const builders = [...dockerfile.matchAll(/^(?:FROM |ARG BUILDER_IMAGE=)golang:([^\s]+)/gm)];
    assert.ok(builders.length > 0, `${file}: pinned default builder required`);
    // Builders may track a newer Alpine than the runtime when the patched Go
    // release has no image for it; outputs are static (CGO_ENABLED=0).
    for (const [, image] of builders) assert.equal(image, `${patchedVersion}-alpine3.24`, file);
    assert.match(dockerfile, /^FROM (?:alpine:3\.23|\$\{RUNTIME_IMAGE\}) AS runtime$/m, `${file}: runtime base`);
    if (file !== 'cmd/ecssynthetic/Dockerfile') assert.match(dockerfile, /FROM .* AS runtime/);
  }
  assert.match(job('image-security'), /labels: \$\{\{ steps.meta.outputs.labels \}\}/);
  assert.match(job('image-security'), /pull: true\s+no-cache-filters: runtime,financeportal\n/);
});

test('Docker context allowlist includes observability sources and the embedded schema', () => {
  const rules = readFileSync(new URL('../../.dockerignore', import.meta.url), 'utf8')
    .split(/\r?\n/);
  for (const rule of [
    '!internal/metering/',
    '!internal/metering/*.go',
    '!internal/localresource/',
    '!internal/localresource/*.go',
    '!internal/observability/',
    '!internal/observability/*.go',
    '!internal/observability/schema/',
    '!internal/observability/schema/observability.v1.schema.json',
  ]) {
    assert.ok(rules.includes(rule), 'missing production context rule: ' + rule);
  }
});

test('Docker context audit checks observability assets and excluded fixtures', () => {
  const audit = job('test').split('- name: Verify Docker build context isolation')[1] ?? '';
  for (const file of [
    'internal/metering/field.go',
    'internal/localresource/errors.go',
    'internal/observability/contract.go',
    'internal/observability/identifiers.go',
    'internal/observability/metrics.go',
    'internal/observability/schema.go',
    'internal/observability/schema/observability.v1.schema.json',
  ]) {
    assert.ok(audit.includes('test -e /context/' + file), 'missing context inclusion check: ' + file);
  }
  for (const file of [
    'internal/metering/ci-probe_test.go',
    'internal/metering/ci-local-config.json',
    'internal/localresource/ci-probe_test.go',
    'internal/localresource/ci-local-config.json',
    'internal/observability/ci-probe_test.go',
    'internal/observability/ci-local-config.json',
    'internal/observability/schema/ci-local-config.json',
  ]) {
    assert.ok(audit.includes('touch ' + file), 'missing excluded context fixture: ' + file);
    assert.ok(audit.includes('test ! -e /context/' + file), 'missing context exclusion check: ' + file);
  }
});
