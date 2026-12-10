import { existsSync, readFileSync, writeFileSync, mkdirSync, mkdtempSync, rmSync, copyFileSync, statSync } from 'node:fs';
import { resolve, dirname, join, relative, sep } from 'node:path';
import { tmpdir } from 'node:os';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { parseArgs } from 'node:util';
import { ROOT } from '../infrastructure/config.js';
import { checkPrivateAccess } from '../infrastructure/private-access.js';
import { JWT_PATTERN, writeJson } from '../infrastructure/safety.js';
import { isRecord } from '../domain/model.js';

export const SKILLS = ['wb-contract-check', 'sync-failure-repro', 'fluid-layout-check'];
export const EXCLUDED = ['.local/secrets/wb-token.md','data.md','data(1).md','nested/data.md','nested/data(1).md','.env','.env.local','nested/.env','nested/.env.production','working.db','working.db-wal','nested/working.sqlite3','working.sqlite3-shm','service.log','nested/service.log.1','logs/current.txt'];
export function command(exe: string, args: readonly string[], cwd = ROOT, timeout = 20000): { code: number; output: string } {
  try { return { code: 0, output: execFileSync(exe, [...args], { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true, timeout }) }; }
  catch { return { code: 1, output: '' }; }
}
export function inTemporary<T>(action: (path: string) => T): T {
  const tempRoot = resolve(tmpdir()); const path = mkdtempSync(join(tempRoot, 'wb-project-check-'));
  try { return action(path); } finally {
    if (dirname(resolve(path)) !== tempRoot || !relative(tempRoot, path).startsWith('wb-project-check-')) throw new Error('unsafe_temporary_cleanup');
    rmSync(path, { recursive: true, force: true });
  }
}
function manifest(root: string): { path: string; sha256: string }[] {
  const value: unknown = JSON.parse(readFileSync(resolve(root, 'docs/source/manifest.json'), 'utf8'));
  if (!isRecord(value) || !Array.isArray(value['files'])) throw new Error('invalid_manifest');
  return value['files'].map(item => { if (!isRecord(item) || typeof item['path'] !== 'string' || typeof item['sha256'] !== 'string') throw new Error('invalid_manifest'); return { path: item['path'], sha256: item['sha256'] }; });
}
export function checkSources(root = ROOT): boolean {
  return manifest(root).every(file => {
    const path = resolve(root, file.path); if (!path.startsWith(resolve(root) + sep)) return false;
    return createHash('sha256').update(readFileSync(path)).digest('hex') === file.sha256;
  }) && !['stocks.csv','stocks(1).csv','data.md','data(1).md','ЗАДАНИЕ.md','ЗАДАНИЕ(1).md'].some(p => existsSync(resolve(root, p)));
}
export function checkSourceFilters(root = ROOT): boolean {
  return manifest(root).every(file => {
    const raw = command('git', ['hash-object','--no-filters','--',file.path], root);
    const filtered = command('git', ['hash-object',`--path=${file.path}`,'--',file.path], root);
    return raw.code === 0 && filtered.code === 0 && raw.output === filtered.output;
  });
}
export function checkSourceBlobs(root = ROOT): boolean {
  return manifest(root).every(file => [':'+file.path,'HEAD:'+file.path].every(ref=>{
    try {const bytes=execFileSync('git',['show',ref],{cwd:root,windowsHide:true,stdio:['ignore','pipe','pipe']});return createHash('sha256').update(bytes).digest('hex')===file.sha256;}catch{return false;}
  }));
}
export function checkGitPatterns(root = ROOT): boolean {
  return inTemporary(path => {
    copyFileSync(resolve(root, '.gitignore'), resolve(path, '.gitignore'));
    if (command('git', ['init','--quiet'], path).code) return false;
    for (const sample of [...EXCLUDED, '.env.example','docs/source/brief.md','tests/fixtures/source/stocks.csv']) {
      mkdirSync(dirname(resolve(path, sample)), { recursive: true }); writeFileSync(resolve(path, sample), 'SYNTHETIC_CANARY');
      const ignored = command('git', ['check-ignore','--no-index','-q','--',sample], path).code === 0;
      if (ignored !== EXCLUDED.includes(sample)) return false;
    }
    const dry = command('git', ['add','--dry-run','--all'], path);
    return dry.code === 0 && EXCLUDED.every(sample => !dry.output.includes(`'${sample}'`));
  });
}
export function checkSkills(root = ROOT): boolean {
  return SKILLS.every(name => {
    const text = readFileSync(resolve(root, '.agents/skills', name, 'SKILL.md'), 'utf8').replaceAll('\r\n','\n');
    const header = /^---\n([\s\S]*?)\n---\n/.exec(text)?.[1]; if (!header) return false;
    const values: Record<string, unknown> = {};
    for (const line of header.split('\n')) { const colon = line.indexOf(':'); if (colon < 1) return false;
      const key = line.slice(0,colon); if (Object.hasOwn(values, key)) return false; values[key] = JSON.parse(line.slice(colon + 1)); }
    return Object.keys(values).length === 2 && values['name'] === name && typeof values['description'] === 'string' && values['description'].length > 0;
  });
}
export function checkLinks(root = ROOT): boolean {
  const documents = ['AGENTS.md','MEMORY.md','README.md','docs/PROJECT.md',...SKILLS.map(n => `.agents/skills/${n}/SKILL.md`)];
  return documents.every(name => {
    const path = resolve(root, name); const text = readFileSync(path, 'utf8');
    return [...text.matchAll(/\[[^\]]+\]\(([^)]+)\)/g)].every(match => {
      const target = match[1]; if (!target) return false; if (/^https?:/.test(target)) return true;
      const [file, anchor] = target.split('#'); const destination = file ? resolve(dirname(path), file) : path;
      if (!destination.startsWith(resolve(root) + sep) || !existsSync(destination) || !statSync(destination).isFile()) return false;
      return !anchor || readFileSync(destination,'utf8').includes(`id="${anchor}"`);
    });
  });
}
export function checkPublicFiles(root = ROOT): boolean {
  const files = command('git', ['ls-files','--cached','--others','--exclude-standard','-z'],root); if (files.code) return false;
  const tracked = command('git', ['ls-files','-z'],root); if (tracked.code) return false;
  const privatePath = resolve(root,'.local/secrets/wb-token.md');
  const secrets = existsSync(privatePath) ? readFileSync(privatePath,'utf8').match(JWT_PATTERN) ?? [] : [];
  function clean(text: string): boolean { JWT_PATTERN.lastIndex = 0; return !JWT_PATTERN.test(text) && !secrets.some(s => text.includes(s)); }
  for (const file of new Set(files.output.split('\0').filter(Boolean))) {
    const path = resolve(root, file); if (!path.startsWith(resolve(root) + sep)) return false;
    if (existsSync(path) && !clean(readFileSync(path,'utf8'))) return false;
  }
  for (const file of tracked.output.split('\0').filter(Boolean)) {
    if (command('git',['check-ignore','--no-index','-q','--',file],root).code === 0) return false;
    const blob = command('git',['show',`:${file}`],root); if (blob.code || !clean(blob.output)) return false;
  }
  if (!command('git',['rev-parse','--verify','HEAD'],root).code) {
    const history = command('git',['log','--all','--format=','--name-only','--','data.md','data(1).md','.local/secrets'],root);
    if (history.code || history.output.trim()) return false;
  }
  return true;
}
export function dockerContext(root = ROOT): string {
  if (command('docker',['version','--format','{{.Server.Version}}'],root).code) return 'unavailable';
  return inTemporary(temp => {
    const context = resolve(temp,'context'); mkdirSync(context); copyFileSync(resolve(root,'.dockerignore'),resolve(context,'.dockerignore'));
    writeFileSync(resolve(context,'Dockerfile'),'FROM scratch\nCOPY . /\n');
    for (const sample of [...EXCLUDED,'.env.example','tests/fixtures/source/stocks.csv']) { mkdirSync(dirname(resolve(context,sample)),{recursive:true}); writeFileSync(resolve(context,sample),'SYNTHETIC_CANARY'); }
    const exported = resolve(temp,'exported');
    const built = command('docker',['build','--output',`type=local,dest=${exported}`,context],temp,120000);
    return !built.code && EXCLUDED.every(p => !existsSync(resolve(exported,p))) && existsSync(resolve(exported,'.env.example')) && existsSync(resolve(exported,'tests/fixtures/source/stocks.csv')) ? 'passed' : 'failed';
  });
}
export function main(): number {
  const args = parseArgs({options:{ feature:{type:'string'},'docker-context':{type:'boolean'} }});
  const checks: Record<string, unknown> = {}; let ok = true;
  const operations = { sources: checkSources, source_git_filters: checkSourceFilters, source_git_blobs:checkSourceBlobs, git_ignore_canaries: checkGitPatterns, public_files_and_git_history: checkPublicFiles, skill_frontmatter: checkSkills, local_links: checkLinks };
  for (const [name, action] of Object.entries(operations)) { let passed = false; try { passed = action(); } catch { /* report only a fixed status */ } checks[name] = { ok: passed }; ok &&= passed; }
  const access = checkPrivateAccess(resolve(ROOT,'.local/secrets/wb-token.md')); checks['private_file_access'] = access; ok &&= access.ok;
  const dockerRules = readFileSync(resolve(ROOT,'.dockerignore'),'utf8').split(/\r?\n/);
  const rules = ['.local','**/data.md','**/data(1).md','**/.env.*','!.env.example','**/*.db','**/*.log'].every(p => dockerRules.includes(p));
  checks['docker_static_rules'] = { ok:rules,evidence:'required_patterns_only_not_engine' }; ok &&= rules;
  const features: Record<string,string> = { contract:'offline_examples_available',sync:'durable_queue_opt_in_default_off',fluid:'server_html_available' };
  const report: Record<string,unknown> = { status:ok?'ok':'failed',checks,features }; let code = ok?0:1;
  const feature = args.values.feature;
  if (feature) { report['requested_feature'] = features[feature] ?? 'unknown'; if (!features[feature]) code=1; }
  if (args.values['docker-context']) { const status=dockerContext(); report['docker_context']=status; if(code===0 && status!=='passed') code=status==='unavailable'?2:1; }
  writeJson(report); return code;
}
if (import.meta.main) { try { process.exitCode=main(); } catch { writeJson({status:'failed',code:'project_check_failed'}); process.exitCode=1; } }
