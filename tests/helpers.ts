import { mkdtempSync, rmSync, mkdirSync, writeFileSync, readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { parse } from 'csv-parse/sync';
import { resolve, dirname, join } from 'node:path';
import { tmpdir } from 'node:os';
import { execFile } from 'node:child_process';
import { loadSettings, ROOT } from '../src/infrastructure/config.js';
import type { Settings } from '../src/infrastructure/config.js';
import type { Catalog, RunReport } from '../src/domain/model.js';
import type { SourceManifest } from '../src/domain/model.js';

export async function temporary<T>(action: (root: string) => Promise<T>): Promise<T> {
  const parent = resolve(tmpdir()); const root = mkdtempSync(join(parent,'wb-service-test-'));
  try { return await action(root); } finally {
    if (dirname(root) !== parent || !root.startsWith(join(parent,'wb-service-test-'))) throw new Error('unsafe_test_cleanup');
    rmSync(root,{ recursive:true,force:true,maxRetries:5,retryDelay:100 });
  }
}
export function settings(root: string, extra: NodeJS.ProcessEnv = {}): Settings {
  return loadSettings({ root, environ: { STOCKS_CSV_PATH: resolve(root,'input.csv'), STATE_DB_PATH: resolve(root,'state.sqlite3'), WB_WAREHOUSE_ID:'1', HTTP_PORT:'0', ...extra } });
}
export function csv(root: string, body = 'баркод;остаток\n00001;3\n'): string {
  const path = resolve(root,'input.csv'); writeFileSync(path,body,'utf8'); ready(path); return path;
}
export function ready(path: string, changes: Partial<SourceManifest> = {}, manifestPath = `${path}.ready.json`): SourceManifest {
  const bytes = readFileSync(path);
  let rows = 0;
  try { rows = Math.max(0, (parse(bytes, { delimiter: ';', bom: true, relax_column_count: true }) as unknown[]).length - 1); } catch { /* Malformed fixtures deliberately use a non-matching row count. */ }
  const manifest: SourceManifest = { schemaVersion: 1, kind: 'full', version: 1, generatedAt: '2026-12-09T00:00:00.000Z', sha256: createHash('sha256').update(bytes).digest('hex'), bytes: bytes.length, rows, ...changes };
  writeFileSync(manifestPath,JSON.stringify(manifest),'utf8'); return manifest;
}
export const catalog: Catalog = { fetchedAt:'2026-12-09T00:00:00.000Z', sizes:[{ chrtId:101,barcodes:['00001'] }] };
export function running(id = 'test-run'): RunReport {
  return { id, mode:'normal', trigger:'cli',status:'running',phase:'read_source',complete:false,startedAt:'2026-12-09T00:00:00.000Z',finishedAt:null,sourceHash:null,reasons:[],counts:{rows:0,barcodes:0,mappedSizes:0,plannedPairs:0,issues:0,accepted:0,confirmed:0} };
}
export function syntheticToken(): string { return ['eyJhbGciOiJIUzI1NiJ9','eyJzeW50aGV0aWMiOnRydWV9','syntheticsignatureonly'].join('.'); }
export function cli(root: string, args: readonly string[], extra: NodeJS.ProcessEnv = {}): Promise<{ code:number; output:string; stderr:string }> {
  const clean = Object.fromEntries(Object.entries(process.env).filter(([key]) => !/^(WB_|STOCKS_|STATE_|SYNC_|HTTP_|SHUTDOWN_)/.test(key)));
  return new Promise(resolveResult => {
    execFile(process.execPath,[resolve(ROOT,'dist/src/main.js'),...args], { cwd:ROOT,windowsHide:true,timeout:20000,
      env:{...clean,STOCKS_CSV_PATH:resolve(root,'input.csv'),STOCKS_MANIFEST_PATH:resolve(root,'input.csv.ready.json'),STATE_DB_PATH:resolve(root,'state.sqlite3'),WB_ACCOUNT_ID:'test-account',WB_WAREHOUSE_ID:'1',WB_READS_ENABLED:'false',WB_WRITES_ENABLED:'false',...extra} },
    (error,stdout,stderr) => resolveResult({ code:error && typeof error.code === 'number' ? error.code : error?1:0,output:stdout,stderr }));
  });
}
export function ensureParent(path: string): void { mkdirSync(dirname(path),{recursive:true}); }
