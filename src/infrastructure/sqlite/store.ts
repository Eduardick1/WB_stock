import Database from 'better-sqlite3';
import { setImmediate as yieldLoop } from 'node:timers/promises';
import type { StateStore } from '../../application/ports.js';
import { AppError, abortIfNeeded, isRecord, sourceInfo } from '../../domain/model.js';
import type { Audit, Catalog, ImportOutcome, Issue, PublishedSource, RunMode, RunReport, Snapshot, SourceInfo, Target } from '../../domain/model.js';
import { issue } from '../../domain/issues.js';
import { migrate, MIGRATIONS } from './migrate.js';
import type { SyncScope } from '../../domain/sync.js';

export function parseRun(text: string): RunReport {
  let value: unknown; try { value = JSON.parse(text); } catch { throw new AppError('invalid_stored_run'); }
  if (!isRecord(value) || typeof value['id'] !== 'string' || !['running','preview','blocked','failed','interrupted','completed','pending','partial'].includes(String(value['status']))
      || !['normal','dry-run'].includes(String(value['mode'])) || !['cli','timer'].includes(String(value['trigger']))
      || typeof value['phase'] !== 'string' || typeof value['complete'] !== 'boolean' || typeof value['startedAt'] !== 'string'
      || !(value['finishedAt'] === null || typeof value['finishedAt'] === 'string') || !(value['sourceHash'] === null || typeof value['sourceHash'] === 'string')
      || !Array.isArray(value['reasons']) || !value['reasons'].every(v => typeof v === 'string') || !isRecord(value['counts'])) throw new AppError('invalid_stored_run');
  for (const name of ['rows','barcodes','mappedSizes','plannedPairs','issues','accepted','confirmed']) {
    const count = value['counts'][name]; if (typeof count !== 'number' || !Number.isSafeInteger(count) || count < 0) throw new AppError('invalid_stored_run');
  }
  return value as unknown as RunReport;
}

export class SqliteStore implements StateStore {
  readonly db: Database.Database;
  constructor(path: string, migrations = MIGRATIONS) {
    this.db = new Database(path, { timeout: 5000 });
    try { this.db.pragma('journal_mode = WAL'); this.db.pragma('foreign_keys = ON'); this.db.pragma('synchronous = FULL'); migrate(this.db, migrations); }
    catch (error) { this.db.close(); throw error instanceof AppError ? error : new AppError('database_open_failed'); }
  }
  createRun(run: RunReport): void { this.db.prepare('INSERT INTO sync_runs VALUES (?,?,?,?)').run(run.id, run.status, run.startedAt, JSON.stringify(run)); }
  saveRun(run: RunReport): void { this.db.prepare('UPDATE sync_runs SET status=?,report=? WHERE id=?').run(run.status, JSON.stringify(run), run.id); }
  saveSnapshot(snapshot: Snapshot): void {
    this.db.prepare('INSERT OR IGNORE INTO snapshots VALUES (?,?,?,?,?)').run(snapshot.hash, snapshot.bytes, snapshot.rows, snapshot.observedAt, snapshot.fileModifiedAt);
  }
  beginImport(runId: string): void { this.db.prepare("INSERT INTO source_imports(run_id,outcome) VALUES (?,'reading')").run(runId); }
  loadPublishedSource(scope?:SyncScope): PublishedSource | null {
    // Unscoped diagnostic callers may inspect a single source, never choose among warehouses.
    if(!scope){if(!this.db.prepare<[],{n:number}>('SELECT count(*) n FROM active_source').get()!.n)return null;const scopes=this.db.prepare<[],SyncScope>('SELECT account,warehouse FROM active_source LIMIT 2').all();if(scopes.length!==1)return null;scope=scopes[0]!;}
    const row = this.db.prepare<[string,number], { run_id: string; source_info: string; entries_import_id: string }>('SELECT i.run_id,i.source_info,i.entries_import_id FROM active_source a JOIN source_imports i ON i.run_id=a.import_id WHERE a.account=? AND a.warehouse=?').get(scope.account,scope.warehouse);
    if (!row) return null;
    return { ...(JSON.parse(row.source_info) as SourceInfo), runId: row.run_id, entriesImportId: row.entries_import_id };
  }
  loadPublishedSnapshot(scope?:SyncScope): Snapshot | null {
    const source=this.loadPublishedSource(scope);if(!source || !source.hash || !source.fileModifiedAt)return null;
    const record=this.db.prepare<[string],{audit_summary:string}>('SELECT audit_summary FROM source_imports WHERE run_id=?').get(source.runId);
    if(!record)return null;
    const audit=JSON.parse(record.audit_summary) as Audit & {partial?:boolean};
    if(audit.partial && !Array.isArray(audit.quarantinedBarcodes))return null; // Old partial generations lack reliable alias lineage.
    const rows=this.db.prepare<[string],{barcode:string;amount:number;source_lines:string}>('SELECT barcode,amount,source_lines FROM import_entries WHERE import_id=?').all(source.entriesImportId);
    return {...audit,...source,hash:source.hash,fileModifiedAt:source.fileModifiedAt,quarantinedBarcodes:audit.quarantinedBarcodes??[],
      entries:rows.map(r=>({barcode:r.barcode,amount:r.amount,lines:JSON.parse(r.source_lines) as number[]})),issues:this.listIssues(source.runId,Number.MAX_SAFE_INTEGER)};
  }
  private async saveIssues(id: string, issues: readonly Issue[]): Promise<void> {
    this.db.prepare('DELETE FROM run_issues WHERE run_id=?').run(id);
    const statement = this.db.prepare('INSERT INTO run_issues VALUES (?,?,?)');
    for (let i = 0; i < issues.length; i += 500) {
      this.db.transaction(() => { issues.slice(i, i + 500).forEach((item, n) => statement.run(id, i + n, JSON.stringify(item))); })();
      await yieldLoop();
    }
  }
  private importSummary(audit: Audit): string {
    return JSON.stringify({ rows: audit.rows, uniqueBarcodes: audit.uniqueBarcodes, quantities: audit.quantities, candidates: audit.entries.length, partial: audit.issues.length > 0, duplicates: audit.duplicates,quarantinedBarcodes:audit.quarantinedBarcodes });
  }
  async saveImport(id: string, snapshot: Snapshot, mode: RunMode, signal: AbortSignal, scope?:SyncScope): Promise<ImportOutcome> {
    if(!scope){const run=this.db.prepare<[string],{report:string}>('SELECT report FROM sync_runs WHERE id=?').get(id);scope=(run?JSON.parse(run.report) as RunReport:null)?.scope??{account:'',warehouse:0};}
    const manifest = snapshot.manifest;
    if (!manifest) throw new AppError('source_not_ready');
    const serialized = JSON.stringify(manifest);
    const previous = this.db.prepare<[string,number], { version: number; manifest: string }>('SELECT version,manifest FROM source_versions WHERE account=? AND warehouse=? ORDER BY version DESC LIMIT 1').get(scope.account,scope.warehouse);
    if (previous && manifest.version < previous.version) throw new AppError('source_version_regression');
    if (previous && manifest.version === previous.version && previous.manifest !== serialized) throw new AppError('source_version_conflict');
    this.saveSnapshot(snapshot);
    this.db.prepare("UPDATE source_imports SET outcome='staging',source_info=?,content_hash=?,audit_summary=? WHERE run_id=?").run(JSON.stringify(sourceInfo(snapshot)), snapshot.hash, this.importSummary(snapshot), id);
    await this.saveIssues(id, snapshot.issues);
    abortIfNeeded(signal);
    const reusable = this.db.prepare<[string], { entries_import_id: string }>("SELECT entries_import_id FROM source_imports WHERE content_hash=? AND outcome IN ('published','preview','unchanged') AND entries_import_id IS NOT NULL LIMIT 1").get(snapshot.hash);
    this.db.prepare('UPDATE source_imports SET entries_import_id=? WHERE run_id=?').run(reusable?.entries_import_id ?? id, id);
    if (previous?.version === manifest.version) {
      this.db.prepare("UPDATE source_imports SET outcome='unchanged' WHERE run_id=?").run(id);
      return 'unchanged';
    }
    const insert = this.db.prepare('INSERT INTO import_entries VALUES (?,?,?,?)');
    for (let i = 0; !reusable && i < snapshot.entries.length; i += 500) {
      abortIfNeeded(signal);
      this.db.transaction(() => { for (const entry of snapshot.entries.slice(i, i + 500)) insert.run(id, entry.barcode, entry.amount, JSON.stringify(entry.lines)); })();
      await yieldLoop();
    }
    abortIfNeeded(signal);
    const outcome = mode === 'normal' ? 'published' : 'preview';
    this.db.transaction(() => {
      if (mode === 'normal') {
        this.db.prepare('INSERT INTO source_versions VALUES (?,?,?,?,?)').run(scope.account,scope.warehouse,manifest.version,id,serialized);
        this.db.prepare('INSERT INTO active_source VALUES (?,?,?) ON CONFLICT(account,warehouse) DO UPDATE SET import_id=excluded.import_id').run(scope.account,scope.warehouse,id);
      }
      this.db.prepare('UPDATE source_imports SET outcome=? WHERE run_id=?').run(outcome, id);
    })();
    return outcome;
  }
  async rejectImport(id: string, code: string, audit: Audit | null, source: SourceInfo | null): Promise<void> {
    const issues = [...(audit?.issues ?? [])];
    if (!issues.some(item => item.code === code)) issues.push(issue(code));
    await this.saveIssues(id, issues);
    this.db.transaction(() => {
      this.db.prepare('DELETE FROM import_entries WHERE import_id=?').run(id);
      this.db.prepare('UPDATE source_imports SET outcome=?,source_info=?,audit_summary=?,error_code=?,entries_import_id=NULL WHERE run_id=?')
        .run(code === 'interrupted' ? 'interrupted' : 'rejected', source ? JSON.stringify(sourceInfo(source)) : null, audit ? this.importSummary(audit) : null, code, id);
    })();
  }
  async savePlan(id: string, targets: readonly Target[], issues: readonly Issue[], signal: AbortSignal): Promise<void> {
    const targetStatement = this.db.prepare('INSERT INTO plan_targets VALUES (?,?,?,?,?)');
    await this.saveIssues(id, issues);
    try {
      for (let i = 0; i < targets.length; i += 500) {
        abortIfNeeded(signal);
        this.db.transaction(() => { for (const target of targets.slice(i, i + 500)) targetStatement.run(id, target.warehouseId, target.chrtId, target.amount, target.current); })();
        await yieldLoop();
      }
      abortIfNeeded(signal);
    } catch (error) {
      this.db.prepare('DELETE FROM plan_targets WHERE run_id=?').run(id);
      throw error;
    }
  }
  loadCatalog(): Catalog | null {
    const generation = this.db.prepare<[], { id: number; fetched_at: string }>('SELECT id,fetched_at FROM catalog_generations WHERE active=1').get();
    if (!generation) return null;
    const sizes = this.db.prepare<[number], { chrt_id: number }>('SELECT chrt_id FROM catalog_sizes WHERE generation=?').all(generation.id);
    const aliases = this.db.prepare<[number], { chrt_id: number; barcode: string }>('SELECT chrt_id,barcode FROM catalog_aliases WHERE generation=?').all(generation.id);
    const map = new Map(sizes.map(s => [s.chrt_id, [] as string[]]));
    for (const alias of aliases) map.get(alias.chrt_id)?.push(alias.barcode);
    return { fetchedAt: generation.fetched_at, sizes: [...map].map(([chrtId, barcodes]) => ({ chrtId, barcodes })) };
  }
  async saveCatalog(catalog: Catalog, signal: AbortSignal): Promise<void> {
    const generation = Number(this.db.prepare('INSERT INTO catalog_generations(fetched_at) VALUES (?)').run(catalog.fetchedAt).lastInsertRowid);
    const sizeStatement = this.db.prepare('INSERT OR IGNORE INTO catalog_sizes VALUES (?,?)');
    const aliasStatement = this.db.prepare('INSERT OR IGNORE INTO catalog_aliases VALUES (?,?,?)');
    try {
      for (let i = 0; i < catalog.sizes.length; i += 500) {
        abortIfNeeded(signal);
        this.db.transaction(() => { for (const size of catalog.sizes.slice(i, i + 500)) {
          sizeStatement.run(generation, size.chrtId); for (const barcode of size.barcodes) aliasStatement.run(generation, size.chrtId, barcode);
        } })();
        await yieldLoop();
      }
      abortIfNeeded(signal);
      this.db.transaction(() => { this.db.prepare('UPDATE catalog_generations SET active=0 WHERE active=1').run();
        this.db.prepare('UPDATE catalog_generations SET active=1 WHERE id=?').run(generation);
        this.db.prepare('DELETE FROM catalog_generations WHERE active=0').run(); })();
    } catch (error) { this.db.prepare('DELETE FROM catalog_generations WHERE id=? AND active=0').run(generation); throw error; }
  }
  listRuns(limit: number, offset = 0): RunReport[] { return this.db.prepare<[number, number], { report: string }>('SELECT report FROM sync_runs ORDER BY started_at DESC,id DESC LIMIT ? OFFSET ?').all(limit, offset).map(r => parseRun(r.report)); }
  hasInputIssues(id:string):boolean{return !!this.db.prepare("SELECT 1 FROM run_issues WHERE run_id=? AND coalesce(json_extract(issue,'$.stage'),'input')<>'wb' LIMIT 1").get(id);}
  listIssues(id: string, limit: number, offset = 0): Issue[] {
    return this.db.prepare<[string, number, number], { issue: string }>('SELECT issue FROM run_issues WHERE run_id=? ORDER BY ordinal LIMIT ? OFFSET ?').all(id, limit, offset).map(row => {
      const value: unknown = JSON.parse(row.issue); if (!isRecord(value) || typeof value['code'] !== 'string') throw new AppError('invalid_stored_issue'); return value as unknown as Issue;
    });
  }
  recoverInterrupted(now: string): number {
    const rows = this.db.prepare<[], { report: string }>("SELECT report FROM sync_runs WHERE status='running'").all();
    this.db.transaction(() => {
      for (const row of rows) { const run = parseRun(row.report); run.status = 'interrupted'; run.phase = 'finished'; run.complete = false;
        const attempt = this.db.prepare<[string], { outcome: ImportOutcome }>('SELECT outcome FROM source_imports WHERE run_id=?').get(run.id);
        if (run.source && attempt) run.source.outcome = ['reading','staging'].includes(attempt.outcome) ? 'interrupted' : attempt.outcome;
        run.finishedAt = now; run.reasons.push('previous_process_terminated'); this.saveRun(run);
        this.db.prepare('DELETE FROM plan_targets WHERE run_id=?').run(run.id); }
      this.db.prepare('DELETE FROM catalog_generations WHERE active=0').run();
      this.db.prepare("DELETE FROM import_entries WHERE import_id IN (SELECT run_id FROM source_imports WHERE outcome IN ('reading','staging'))").run();
      this.db.prepare("UPDATE source_imports SET outcome='interrupted',error_code='previous_process_terminated',entries_import_id=NULL WHERE outcome IN ('reading','staging')").run();
    })();
    return rows.length;
  }
  close(): void { if (this.db.open) this.db.close(); }
}
