import { buildPlan } from '../domain/plan.js';
import { AppError, ImportFailure, abortIfNeeded, errorCode, sourceInfo } from '../domain/model.js';
import type { Observation, RunMode, RunReport, RunTrigger, Snapshot } from '../domain/model.js';
import type { SourceReader, StateStore, WbReader } from './ports.js';

export interface SyncDependencies { source: SourceReader; state: StateStore; wb: WbReader | null; now: () => Date; createId: () => string; }
export interface SyncOptions { path: string; manifestPath: string; warehouseId: number | null; mode: RunMode; trigger: RunTrigger; signal: AbortSignal; catalogRefreshMs: number; }
export function createSyncOnce(dependencies: SyncDependencies): (options: SyncOptions) => Promise<RunReport> {
  let active = false;
  return async options => {
    if (active) throw new AppError('sync_already_running');
    active = true;
    const run: RunReport = { id: dependencies.createId(), mode: options.mode, trigger: options.trigger, status: 'running', phase: 'read_source', complete: false,
      startedAt: dependencies.now().toISOString(), finishedAt: null, sourceHash: null, reasons: [],
      counts: { rows: 0, barcodes: 0, mappedSizes: 0, plannedPairs: 0, issues: 0, accepted: 0, confirmed: 0 } };
    let snapshot: Snapshot | null = null; let imported = false;
    try {
      dependencies.state.createRun(run);
      dependencies.state.beginImport(run.id);
      abortIfNeeded(options.signal);
      snapshot = await dependencies.source.read(options.path, options.signal, options.manifestPath);
      run.sourceHash = snapshot.hash; run.counts.rows = snapshot.rows; run.counts.barcodes = snapshot.uniqueBarcodes;
      run.counts.issues = snapshot.issues.length;
      run.source = { ...sourceInfo(snapshot), outcome: 'staging' };
      run.phase = 'import'; dependencies.state.saveRun(run);
      run.source.outcome = await dependencies.state.saveImport(run.id, snapshot, options.mode, options.signal);
      imported = true;
      run.phase = 'read_catalog'; dependencies.state.saveRun(run);
      let catalog = dependencies.state.loadCatalog();
      let warehouseId = options.warehouseId;
      let observations: Observation[] = [];
      if (dependencies.wb && options.warehouseId !== null) {
        const warehouses = await dependencies.wb.readWarehouses(options.signal);
        if (!warehouses.some(w=>w.id === options.warehouseId)) { run.reasons.push('configured_warehouse_not_found'); warehouseId = null; }
        else {
          const age = catalog ? dependencies.now().getTime() - Date.parse(catalog.fetchedAt) : NaN;
          if (!catalog || !Number.isFinite(age) || age < 0 || age >= options.catalogRefreshMs) {
            catalog = await dependencies.wb.readCatalog(options.signal);
            await dependencies.state.saveCatalog(catalog, options.signal);
          }
          observations = await dependencies.wb.readStocks(options.warehouseId, catalog.sizes.map(s => s.chrtId), options.signal);
        }
      }
      abortIfNeeded(options.signal);
      run.phase = 'plan'; dependencies.state.saveRun(run);
      const plan = buildPlan(snapshot, catalog, warehouseId, observations);
      run.reasons.push(...plan.reasons);
      run.counts.mappedSizes = plan.targets.length; run.counts.plannedPairs = plan.targets.length; run.counts.issues = plan.issues.length;
      if (plan.issues.length) run.reasons.push('input_quarantine');
      run.phase = 'persist'; dependencies.state.saveRun(run);
      await dependencies.state.savePlan(run.id, plan.targets, plan.issues, options.signal);
      run.complete = run.reasons.length === 0;
      if (options.mode === 'normal') { run.status = 'blocked'; run.complete = false; run.reasons.push('wb_writes_blocked_O1_O6'); }
      else run.status = 'preview';
    } catch (error) {
      const code = errorCode(error, options.signal);
      if (!imported) {
        const audit = error instanceof ImportFailure ? error.audit : snapshot;
        const info = error instanceof ImportFailure ? error.source : run.source ?? null;
        await dependencies.state.rejectImport(run.id, code, audit, info);
        if (audit) { run.counts.rows = audit.rows; run.counts.barcodes = audit.uniqueBarcodes; }
        run.counts.issues = (audit?.issues.length ?? 0) + (audit?.issues.some(i => i.code === code) ? 0 : 1);
        if (info) { run.source = { ...sourceInfo(info), outcome: code === 'interrupted' ? 'interrupted' : 'rejected' }; run.sourceHash = info.hash; }
      }
      run.status = code === 'interrupted' ? 'interrupted' : ['source_missing','source_not_ready','source_changed_during_read'].includes(code) ? 'blocked' : 'failed';
      run.reasons.push(code); run.complete = false;
    } finally {
      run.finishedAt = dependencies.now().toISOString(); run.phase = 'finished';
      try { dependencies.state.saveRun(run); } finally { active = false; }
    }
    return run;
  };
}
export function runExitCode(run: RunReport): number {
  if (run.status === 'failed') return 1;
  return run.status === 'preview' && run.complete ? 0 : 2;
}
