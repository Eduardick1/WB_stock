import type Database from 'better-sqlite3';
import type { ManagerReadPort } from '../../application/ports.js';
import type { Issue,Origin,RunReport } from '../../domain/model.js';
import type { ManagerMetrics,ManagerPosition,ManagerQuery,ManagerSnapshot,Page } from '../../domain/manager.js';
import type { SyncScope } from '../../domain/sync.js';
import { SqliteStore,parseRun } from './store.js';
import { SqliteSyncQueue } from './sync-queue.js';

const scopeSql="json_extract(report,'$.scope.account')=? AND json_extract(report,'$.scope.warehouse')=?";
const normalSql="json_extract(report,'$.mode')='normal' AND coalesce(json_extract(report,'$.kind'),'sync')='sync'";
const states={all:'1',pending:"p.state IN ('ready','verify')",problems:"p.state IN ('wait_source','data_error','exhausted')",confirmed:"p.state='confirmed'"};
const diagnostics="WITH diagnostics AS (SELECT issue FROM run_issues WHERE run_id=? UNION SELECT issue FROM run_issues WHERE run_id=? AND coalesce(json_extract(issue,'$.stage'),'input')<>'wb')";
export class SqliteManagerRead implements ManagerReadPort {
  private readonly db:Database.Database;
  constructor(private readonly store:SqliteStore,private readonly queue:SqliteSyncQueue,private readonly scope:SyncScope,private readonly now:()=>Date,private readonly canWriteWb:boolean){this.db=store.db;}
  status(){return {canWriteWb:this.canWriteWb,publishedSource:this.store.loadPublishedSource(this.scope),runs:this.store.listRuns(50),queue:this.queue.summary(this.scope),positions:this.queue.positions(this.scope,100,0,true)};}
  read(query:ManagerQuery):ManagerSnapshot {
    return this.db.transaction(()=>{
      const s=this.scope;const bindings=[s.account,s.warehouse];
      const newest=this.db.prepare('SELECT report FROM sync_runs WHERE '+scopeSql+' AND '+normalSql+' ORDER BY started_at DESC,rowid DESC LIMIT 1').get(...bindings) as {report:string}|undefined;
      const historical=this.db.prepare("SELECT report FROM sync_runs WHERE json_extract(report,'$.scope') IS NULL AND "+normalSql+' ORDER BY started_at DESC,rowid DESC LIMIT 1').get() as {report:string}|undefined;
      const latest=newest?parseRun(newest.report):historical?parseRun(historical.report):null;
      const success=this.db.prepare("SELECT report FROM sync_runs WHERE "+scopeSql+" AND "+normalSql+" AND status='completed' AND json_extract(report,'$.complete')=1 AND json_extract(report,'$.finishedAt') IS NOT NULL ORDER BY json_extract(report,'$.finishedAt') DESC,rowid DESC LIMIT 1").get(...bindings) as {report:string}|undefined;
      const metrics=this.metrics(latest);
      const applied=this.queue.applied(s);const published=this.store.loadPublishedSource(s);const now=this.now();const timestamp=applied?.generatedAt??published?.manifest?.generatedAt;
      const formed=timestamp?Date.parse(timestamp):NaN;
      const sourceClockError=Number.isFinite(formed)&&formed>now.getTime();
      const age=Number.isFinite(formed)&&!sourceClockError?now.getTime()-formed:null;
      const zero=this.db.prepare("SELECT count(*) count,sum(zero_pending_since IS NULL OR zero_pending_since>?) unknownAge,min(CASE WHEN zero_pending_since<=? THEN zero_pending_since END) oldestSince FROM sync_positions WHERE account=? AND warehouse=? AND amount=0 AND state<>'confirmed'").get(now.getTime(),now.getTime(),...bindings) as {count:number;unknownAge:number|null;oldestSince:number|null};
      const account=this.db.prepare('SELECT error FROM sync_accounts WHERE account=?').get(s.account) as {error:string|null}|undefined;
      const pending=this.db.prepare("SELECT count(*) count,sum(pending_since IS NULL OR pending_since>?) unknownAge,min(CASE WHEN pending_since<=? THEN pending_since END) oldestSince FROM sync_positions WHERE account=? AND warehouse=? AND state<>'confirmed'").get(now.getTime(),now.getTime(),...bindings) as {count:number;unknownAge:number|null;oldestSince:number|null};
      const historyWhere='('+scopeSql+" OR json_extract(report,'$.scope') IS NULL)";
      const totalRuns=this.count('SELECT count(*) n FROM sync_runs WHERE '+historyWhere,bindings);
      const runs=this.db.prepare('SELECT report FROM sync_runs WHERE '+historyWhere+' ORDER BY started_at DESC,rowid DESC LIMIT 20 OFFSET ?').all(...bindings,(query.runsPage-1)*20) as {report:string}[];
      return {asOf:now.toISOString(),scope:s,canWriteWb:this.canWriteWb,query,latestAttempt:latest,lastSuccess:success?parseRun(success.report):null,
        metrics,publishedSource:published,appliedSource:applied,sourceAgeMs:age,sourceClockError,queue:this.queue.summary(s),accountError:account?.error??null,
        zero:{count:zero.count,unknownAge:zero.unknownAge??0,oldestSince:zero.oldestSince,ageMs:zero.oldestSince===null?null:now.getTime()-zero.oldestSince},
        pending:{count:pending.count,unknownAge:pending.unknownAge??0,oldestSince:pending.oldestSince,ageMs:pending.oldestSince===null?null:now.getTime()-pending.oldestSince},
        positions:this.positions(query),errors:this.errors(query,latest),runs:{items:runs.map(r=>parseRun(r.report)),total:totalRuns,page:query.runsPage,pageSize:20},legacy:!!latest&&!latest.scope};
    }).deferred();
  }
  private count(sql:string,args:(string|number)[]):number{return (this.db.prepare(sql).get(...args) as {n:number}).n;}
  private metrics(run:RunReport|null):ManagerMetrics {
    const result:ManagerMetrics={available:run?.metricsVersion===1,confirmedChanges:0,matched:0,unknownMatched:0,rejectedBarcodes:0,unidentifiedRows:0,wbRejectedSizes:0};
    if(!run)return result;
    const rows=this.db.prepare("SELECT kind,count(*) n FROM (SELECT position_id,max(CASE match_kind WHEN 'confirmed_change' THEN 3 WHEN 'unknown_match' THEN 2 WHEN 'matched' THEN 1 ELSE 0 END) kind FROM sync_attempts WHERE run_id=? AND verification='matched' GROUP BY position_id) GROUP BY kind").all(run.id) as {kind:number;n:number}[];
    for(const r of rows){if(r.kind===3)result.confirmedChanges=r.n;if(r.kind===2)result.unknownMatched=r.n;if(r.kind===1)result.matched=r.n;}
    const rejected=this.db.prepare(diagnostics+" SELECT count(DISTINCT CASE WHEN coalesce(json_extract(issue,'$.stage'),'input')<>'wb' AND json_extract(issue,'$.barcode')<>'[identifier]' THEN json_extract(issue,'$.barcode') END) rejectedBarcodes,count(DISTINCT CASE WHEN coalesce(json_extract(issue,'$.stage'),'input')<>'wb' AND (json_extract(issue,'$.barcode') IS NULL OR json_extract(issue,'$.barcode')='[identifier]') THEN json_extract(issue,'$.line') END) unidentifiedRows,count(DISTINCT CASE WHEN json_extract(issue,'$.rejected')=1 THEN json_extract(issue,'$.chrtId') END) wbRejectedSizes FROM diagnostics").get(run.id,run.diagnosticsRunId??'') as {rejectedBarcodes:number;unidentifiedRows:number;wbRejectedSizes:number};
    return {...result,...rejected};
  }
  private errors(q:ManagerQuery,run:RunReport|null):Page<Issue>{
    const args:(string|number)[]=[run?.id??'',run?.diagnosticsRunId??''];const where=q.barcode?" WHERE json_extract(issue,'$.barcode')=?":'';if(q.barcode)args.push(q.barcode);
    const total=this.count(diagnostics+' SELECT count(*) n FROM diagnostics'+where,args);
    const rows=this.db.prepare(diagnostics+" SELECT issue FROM diagnostics"+where+" ORDER BY coalesce(json_extract(issue,'$.line'),0),coalesce(json_extract(issue,'$.barcode'),''),json_extract(issue,'$.code') LIMIT 50 OFFSET ?").all(...args,(q.errorsPage-1)*50) as {issue:string}[];
    return {items:rows.map(r=>JSON.parse(r.issue) as Issue),total,page:q.errorsPage,pageSize:50};
  }
  private positions(q:ManagerQuery):Page<ManagerPosition>{
    const args:(string|number)[]=[this.scope.account,this.scope.warehouse];
    const where='p.account=? AND p.warehouse=? AND '+states[q.state]+(q.barcode?' AND p.id IN (SELECT position_id FROM sync_position_origins WHERE barcode=?)':'');if(q.barcode)args.push(q.barcode);
    const total=this.count('SELECT count(*) n FROM sync_positions p WHERE '+where,args);
    const rows=this.db.prepare('SELECT p.id,p.chrt_id chrtId,p.amount,p.source_version sourceVersion,p.state,p.observed_amount observedAmount,p.confirmed_amount confirmedAmount,p.error,p.origin_version originVersion,p.zero_pending_since zeroPendingSince,a.started_at lastAttemptAt FROM sync_positions p LEFT JOIN sync_attempts a ON a.id=p.last_attempt WHERE '+where+' ORDER BY p.id LIMIT 50 OFFSET ?').all(...args,(q.positionsPage-1)*50) as Omit<ManagerPosition,'origins'|'originCount'>[];
    const items=rows.map(row=>{
      const refs=this.db.prepare('SELECT barcode,source_line line FROM sync_position_origins WHERE position_id=?'+(q.barcode?' AND barcode=?':'')+' ORDER BY barcode,source_line LIMIT 5').all(row.id,...(q.barcode?[q.barcode]:[])) as Origin[];
      const originCount=this.count('SELECT count(*) n FROM sync_position_origins WHERE position_id=?'+(q.barcode?' AND barcode=?':''),[row.id,...(q.barcode?[q.barcode]:[])]);
      return {...row,origins:refs,originCount};
    });
    return {items,total,page:q.positionsPage,pageSize:50};
  }
}
