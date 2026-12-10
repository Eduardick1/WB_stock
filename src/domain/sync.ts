import type { Observation, Target, WbFailure } from './model.js';
export type PositionState = 'ready' | 'verify' | 'confirmed' | 'wait_source' | 'data_error' | 'exhausted';
export interface SyncScope { account: string; warehouse: number; }
export interface SourceEpoch { version: number; generatedAt: string; importId: string; planRunId?:string; }
export interface QueueClaim extends SyncScope {
  id: number; chrtId: number; amount: number; revision: number; sourceVersion: number; sourceTime: string;
  cause: 'source' | 'stale_zero'; operation: 'put' | 'read'; attempt: string; risk: boolean; writes: number; probes: number;
}
export interface QueueSummary { ready: number; verify: number; confirmed: number; wait_source: number; data_error: number; exhausted: number; active: number; accountPaused: boolean; cooldownUntil: number; nextAt: number | null; }
export interface QueuePosition { id: number; chrtId: number; amount: number; revision: number; sourceVersion: number; state: PositionState; confirmedAmount: number | null; observedAmount: number | null; lastAttempt: string | null; error: string | null; }
export interface ApplyTargets { scope: SyncScope; source: SourceEpoch; targets: readonly Target[]; complete: boolean; now: number; }
export interface SyncQueue {
  apply(input: ApplyTargets): number;
  applied(scope: SyncScope): SourceEpoch | null;
  stale(scope: SyncScope, now: number, maxAge: number): boolean;
  claim(scope: SyncScope, now: number, cutoff: number, size: number, createId: () => string, runId?:string): QueueClaim[];
  beginPut(claims: readonly QueueClaim[], now: number, maxAge: number): boolean;
  delivery(claims: readonly QueueClaim[], result: 'accepted' | 'unknown' | 'rejected' | 'deferred' | 'not_sent', failure: WbFailure | undefined, now: number, delay: number): void;
  observe(claim: QueueClaim, value: Observation | undefined, now: number, delay: number, afterPut: boolean): boolean;
  observeBatch(items:readonly {claim:QueueClaim;value:Observation|undefined;delay:number}[],now:number,afterPut:boolean):number[];
  readFailed(claims: readonly QueueClaim[], failure: WbFailure, now: number, delay: number): void;
  summary(scope: SyncScope): QueueSummary;
  positions(scope: SyncScope, limit: number, offset?: number, unfinishedOnly?: boolean): QueuePosition[];
  reconcile(scope: SyncScope, claims: readonly QueuePosition[], observations: readonly Observation[], now: number): void;
  unblock(scope: SyncScope, now: number, chrtId?: number): void;
  recover(now: number): void;
  pause(account: string, failure: WbFailure, now: number): void;
}
