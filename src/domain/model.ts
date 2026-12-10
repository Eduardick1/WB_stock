export class AppError extends Error {
  constructor(readonly code: string) { super(code); this.name = 'AppError'; }
}
export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
export const isId = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value > 0;
export function abortIfNeeded(signal: AbortSignal): void { if (signal.aborted) throw new AppError('interrupted'); }
export function errorCode(error: unknown, signal?: AbortSignal): string {
  return signal?.aborted ? 'interrupted' : error instanceof AppError ? error.code : 'internal_error';
}
export interface Issue { code: string; message?: string; line?: number; lines?: number[]; barcode?: string; chrtId?:number; stage?:'wb'; rejected?:boolean; sourceVersion?:number; }
export interface Entry { barcode: string; amount: number; lines: number[]; }
export type QuantityKind = 'positive' | 'zero' | 'negative' | 'fractional' | 'non_numeric' | 'empty' | 'out_of_range';
export interface Duplicate { barcode: string; lines: number[]; amounts: (number | null)[]; conflict: boolean; }
export interface Audit {
  rows: number; uniqueBarcodes: number; quantities: Record<QuantityKind, number>;
  duplicates: Duplicate[]; issues: Issue[]; entries: Entry[]; quarantinedBarcodes: string[];
}
export interface SourceManifest {
  schemaVersion: 1; kind: 'full'; version: number; generatedAt: string; sha256: string; bytes: number; rows: number;
}
export interface SourceInfo {
  manifest: SourceManifest | null; hash: string | null; bytes: number; readStartedAt: string; observedAt: string; fileModifiedAt: string | null;
}
export interface Snapshot extends Audit, SourceInfo { hash: string; fileModifiedAt: string; }
export class ImportFailure extends AppError {
  constructor(code: string, readonly audit: Audit | null = null, readonly source: SourceInfo | null = null) { super(code); }
}
export type ImportOutcome = 'reading' | 'staging' | 'published' | 'preview' | 'unchanged' | 'rejected' | 'interrupted';
export interface ImportReport extends SourceInfo { outcome: ImportOutcome; }
export interface PublishedSource extends SourceInfo { runId: string; entriesImportId: string; }
export function sourceInfo(source: SourceInfo): SourceInfo {
  return { manifest: source.manifest, hash: source.hash, bytes: source.bytes, readStartedAt: source.readStartedAt, observedAt: source.observedAt, fileModifiedAt: source.fileModifiedAt };
}
export interface Catalog { sizes: { chrtId: number; barcodes: string[] }[]; fetchedAt: string; }
export interface Observation { chrtId: number; amount: number; }
export interface WarehouseInfo { id: number; deliveryType: number | null; isDeleting: boolean | null; isProcessing: boolean | null; }
export interface StockBatch { warehouseId: number; stocks: { chrtId: number; amount: number }[]; }
export interface WbFailure { code: string; kind: 'auth' | 'data' | 'rate_limit' | 'temporary' | 'protocol' | 'scope'; status?: number; remoteCodes?: string[]; affectedIds?: number[]; retryAt?: string; }
export interface WriteAttempt {
  delivery: 'accepted' | 'rejected' | 'unknown' | 'deferred';
  verification: 'matched' | 'mismatch' | 'unavailable' | 'not_requested';
  observations: Observation[]; error?: WbFailure; verificationError?: WbFailure;
}
export interface Origin { barcode:string; line:number; }
export interface Target { warehouseId: number; chrtId: number; amount: number; current: number | null; origins?:Origin[]; }
export interface Plan { targets: Target[]; issues: Issue[]; reasons: string[]; }
export type RunStatus = 'running' | 'preview' | 'blocked' | 'failed' | 'interrupted' | 'completed' | 'pending' | 'partial';
export type RunMode = 'normal' | 'dry-run';
export type RunTrigger = 'cli' | 'timer';
export interface RunReport {
  scope?:import('./sync.js').SyncScope; metricsVersion?:1; diagnosticsRunId?:string;
  id: string; mode: RunMode; trigger: RunTrigger; status: RunStatus; phase: string;
  complete: boolean; startedAt: string; finishedAt: string | null; sourceHash: string | null;
  source?: ImportReport;
  queue?: import('./sync.js').QueueSummary;
  kind?: 'sync' | 'reconcile';
  reasons: string[]; counts: { rows: number; barcodes: number; mappedSizes: number; plannedPairs: number; issues: number; accepted: number; confirmed: number };
}
