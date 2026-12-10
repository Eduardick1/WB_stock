import type { Audit, Catalog, ImportOutcome, Issue, Observation, PublishedSource, RunMode, RunReport, Snapshot, SourceInfo, StockBatch, Target, WarehouseInfo, WriteAttempt } from '../domain/model.js';
import type { SyncScope } from '../domain/sync.js';

export interface SourceReader { read(path: string, signal: AbortSignal, manifestPath?: string): Promise<Snapshot>; }
export interface ManagerReadPort {
  read(query:import('../domain/manager.js').ManagerQuery):import('../domain/manager.js').ManagerSnapshot;
  status():import('../domain/manager.js').LegacyStatus;
}
export interface WbReader {
  readWarehouses(signal: AbortSignal): Promise<WarehouseInfo[]>;
  readCatalog(signal: AbortSignal): Promise<Catalog>;
  readStocks(warehouse: number, ids: readonly number[], signal: AbortSignal): Promise<Observation[]>;
}
export interface WbWriter { writeBatch(batch: StockBatch, signal: AbortSignal): Promise<WriteAttempt>; }
export interface WbSender { putOnce(batch: StockBatch, signal: AbortSignal, beforeSend: () => boolean): Promise<WriteAttempt>; }
export interface StateStore {
  createRun(run: RunReport): void;
  saveRun(run: RunReport): void;
  saveSnapshot(snapshot: Snapshot): void;
  beginImport(runId: string): void;
  saveImport(runId: string, snapshot: Snapshot, mode: RunMode, signal: AbortSignal, scope?:SyncScope): Promise<ImportOutcome>;
  rejectImport(runId: string, code: string, audit: Audit | null, source: SourceInfo | null): Promise<void>;
  loadPublishedSource(scope?:SyncScope): PublishedSource | null;
  loadPublishedSnapshot(scope?:SyncScope): Snapshot | null;
  savePlan(runId: string, targets: readonly Target[], issues: readonly Issue[], signal: AbortSignal): Promise<void>;
  loadCatalog(): Catalog | null;
  saveCatalog(catalog: Catalog, signal: AbortSignal): Promise<void>;
  listRuns(limit: number, offset?: number): RunReport[];
  listIssues(runId: string, limit: number, offset?: number): Issue[];
  hasInputIssues(runId:string):boolean;
  recoverInterrupted(now: string): number;
  close(): void;
}
