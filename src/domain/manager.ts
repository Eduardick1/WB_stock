import type { Issue, Origin, PublishedSource, RunReport } from './model.js';
import type { PositionState,QueueSummary,SourceEpoch,SyncScope } from './sync.js';
export type ManagerState='all'|'pending'|'problems'|'confirmed';
export interface ManagerQuery { barcode:string;state:ManagerState;positionsPage:number;errorsPage:number;runsPage:number; }
export const defaultManagerQuery:ManagerQuery={barcode:'',state:'all',positionsPage:1,errorsPage:1,runsPage:1};
export interface Page<T> { items:T[];total:number;page:number;pageSize:number; }
export interface ManagerPosition {
  id:number;chrtId:number;amount:number;sourceVersion:number;state:PositionState;observedAmount:number|null;confirmedAmount:number|null;
  lastAttemptAt:number|null;error:string|null;originVersion:number|null;origins:Origin[];originCount:number;zeroPendingSince:number|null;
}
export interface ManagerMetrics { available:boolean;confirmedChanges:number;matched:number;unknownMatched:number;rejectedBarcodes:number;unidentifiedRows:number;wbRejectedSizes:number; }
export interface ManagerSnapshot {
  asOf:string;scope:SyncScope;canWriteWb:boolean;query:ManagerQuery;latestAttempt:RunReport|null;lastSuccess:RunReport|null;
  metrics:ManagerMetrics;publishedSource:PublishedSource|null;appliedSource:SourceEpoch|null;sourceAgeMs:number|null;sourceClockError:boolean;
  queue:QueueSummary;accountError:string|null;zero:{count:number;unknownAge:number;oldestSince:number|null;ageMs:number|null};
  pending:{count:number;unknownAge:number;oldestSince:number|null;ageMs:number|null};
  positions:Page<ManagerPosition>;errors:Page<Issue>;runs:Page<RunReport>;legacy:boolean;
}
export interface LegacyStatus {canWriteWb:boolean;publishedSource:PublishedSource|null;runs:RunReport[];queue:QueueSummary;positions:import('./sync.js').QueuePosition[];}
