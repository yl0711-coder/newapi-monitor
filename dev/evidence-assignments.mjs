const names = [
  'AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'AWS_SESSION_TOKEN',
  'MONITOR_SESSION_SECRET', 'MONITOR_UPSTREAM_CREDENTIAL_SECRET',
  'MONITOR_CLOUDWATCH_EVIDENCE_HMAC_KEY', 'MONITOR_CLOUDWATCH_EVIDENCE_HMAC_KEY_ID',
  'MONITOR_NGINX_EVIDENCE_HMAC_KEY', 'MONITOR_NGINX_EVIDENCE_HMAC_KEY_ID',
  'MONITOR_PROD_BASIC_PASSWORD', 'MONITOR_PROD_LOGIN_PASSWORD',
  'MONITOR_USAGE_REDIS_PASSWORD', 'NEWAPI_LOG_DSN', 'PASSWORD', 'TOKEN', 'DSN', 'HMAC', 'SECRET', 'AUTHORIZATION', 'COOKIE', 'SESSION_SECRET', 'API_KEY',
];
const assignment = new RegExp(`(?:^|[\\s"'{,])(${names.join('|')})["']?\\s*(?:=|:)\\s*("[^"]*"|'[^']*'|[^,\\r\\n}\\]]*)`, 'gim');
const redacted = value => {
  const normalized = value.trim().replace(/^['"]|['"]$/g, '').trim().toLowerCase();
  return normalized === '' || normalized === '<redacted>' || normalized === '[redacted]' || normalized === 'null' || normalized === 'true' || normalized === 'false';
};

export function evidenceAssignments(text) {
  return Array.from(text.matchAll(assignment), match => ({
    variable: match[1], line: text.slice(0, match.index).split('\n').length, redacted: redacted(match[2])
  }));
}

export function assertSafeEvidence(text) {
  const hit = evidenceAssignments(text).find(item => !item.redacted);
  if (hit) throw new Error('Evidence blocked at line ' + hit.line + ' (' + hit.variable + ')');
}
