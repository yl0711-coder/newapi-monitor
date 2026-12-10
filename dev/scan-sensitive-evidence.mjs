import fs from 'node:fs';
import path from 'node:path';
import {evidenceAssignments} from './evidence-assignments.mjs';

const args = process.argv.slice(2);
let roots = [];
let output = '';
for (let i = 0; i < args.length; i += 1) {
  if (args[i] === '--root' && args[i + 1]) roots.push(path.resolve(args[++i]));
  else if (args[i] === '--out' && args[i + 1]) output = path.resolve(args[++i]);
  else throw new Error('Usage: node dev/scan-sensitive-evidence.mjs --root DIR [--root DIR ...] [--out FILE]');
}
if (!roots.length) throw new Error('at least one --root is required');

const imageExtensions = new Set(['.png', '.jpg', '.jpeg', '.webp', '.gif']);
const filesUnder = root => {
  const files = [];
  const visit = directory => {
    for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
      const full = path.join(directory, entry.name);
      if (entry.isDirectory()) visit(full);
      else if (entry.isFile()) files.push(full);
    }
  };
  visit(root);
  return files;
};

const report = { at: new Date().toISOString(), roots, files_scanned: 0, assignment_hits: [], screenshot_files: [], unsafe_hits: [] };
for (const root of roots) {
  if (!fs.existsSync(root)) throw new Error(`evidence root does not exist: ${root}`);
  for (const file of filesUnder(root)) {
    if (output && path.resolve(file) === output) continue;
    report.files_scanned += 1;
    if (imageExtensions.has(path.extname(file).toLowerCase())) {
      report.screenshot_files.push(path.relative(process.cwd(), file).replaceAll('\\', '/'));
      continue;
    }
    let text;
    try { text = fs.readFileSync(file, 'utf8'); } catch { continue; }
    for (const field of evidenceAssignments(text)) {
      const item = { file: path.relative(process.cwd(), file).replaceAll('\\', '/'), ...field };
      report.assignment_hits.push(item);
      if (!item.redacted) report.unsafe_hits.push({ file: item.file, variable: item.variable, line: item.line });
    }
  }
}
report.status = report.unsafe_hits.length === 0 && report.screenshot_files.length === 0 ? 'pass' : 'review_required';
if (output) {
  fs.mkdirSync(path.dirname(output), { recursive: true });
  fs.writeFileSync(output, `${JSON.stringify(report, null, 2)}\n`, { encoding: 'utf8', mode: 0o600 });
}
console.log(JSON.stringify({ status: report.status, files_scanned: report.files_scanned, assignment_hits: report.assignment_hits.length, unsafe_hits: report.unsafe_hits.length, screenshot_files: report.screenshot_files.length, evidence: output || null }));
if (report.status !== 'pass') process.exitCode = 2;
