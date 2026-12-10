import { buildPlan } from '../domain/plan.js';
import { AppError, ImportFailure, abortIfNeeded, errorCode, sourceInfo } from '../domain/model.js';
import type { RunMode, RunReport, RunTrigger, Snapshot, WbFailure } from '../domain/model.js';
import type { SyncQueue, SyncScope } from '../domain/sync.js';
import type { SourceReader, StateStore, WbReader, WbSender } from './ports.js';
import { createDispatcher } from './dispatch.js';

export type SyncEvent={type:'started'|'read_start'|'read_end'|'import_published'|'targets_applied'|'prepared'|'batch_verified'|'finished';run:RunReport};
export interface SyncDependencies { source:SourceReader;state:StateStore;wb:WbReader|null;sender?:WbSender|null;queue?:SyncQueue;now:()=>Date;createId:()=>string;random?:()=>number;onEvent?:(event:SyncEvent)=>void; }
export interface SyncOptions {
  path:string;manifestPath:string;warehouseId:number|null;mode:RunMode;trigger:RunTrigger;signal:AbortSignal;catalogRefreshMs:number;
  writesEnabled?:boolean;accountId?:string;sourceMaxAgeMs?:number;batchSize?:number;concurrency?:number;poll?:boolean;reconcile?:boolean;resumeAuth?:boolean;retryPosition?:number;
}
function failure(error:unknown):WbFailure {
  return typeof error==='object'&&error!==null&&'failure' in error?(error as {failure:WbFailure}).failure:{code:errorCode(error),kind:'protocol'};
}
export function createSyncOnce(d:SyncDependencies):(o:SyncOptions)=>Promise<RunReport>{
  let preparing=false;let recovered=false;
  return async o=>{
    if(preparing)throw new AppError('sync_already_running');
    preparing=true;
    let ownsPreparation=true;
    const run:RunReport={id:d.createId(),kind:o.reconcile?'reconcile':'sync',mode:o.mode,trigger:o.trigger,status:'running',phase:'read_source',complete:false,
      startedAt:d.now().toISOString(),finishedAt:null,sourceHash:null,reasons:[],counts:{rows:0,barcodes:0,mappedSizes:0,plannedPairs:0,issues:0,accepted:0,confirmed:0}};
    const scope:SyncScope={account:o.accountId??'',warehouse:o.warehouseId??0};
    run.scope=scope;run.metricsVersion=1;
    const enabled=!!(o.writesEnabled&&d.queue&&d.sender&&d.wb&&scope.account&&scope.warehouse);
    const maxAge=o.sourceMaxAgeMs??3600000;
    let snapshot:Snapshot|null=null;let begun=false;let imported=false;let checkedWarehouse=false;
    try{
      d.state.createRun(run);
      d.onEvent?.({type:'started',run});
      if(enabled&&o.mode==='normal'&&!recovered){d.queue!.recover(d.now().getTime());recovered=true;}
      if(enabled&&o.mode==='normal'&&!o.reconcile)d.queue!.stale(scope,d.now().getTime(),maxAge);
      if(o.mode==='normal'&&d.queue){
        if(o.resumeAuth){if(!enabled)throw new AppError('resume_requires_enabled_writes');d.queue.unblock(scope,d.now().getTime());}
        if(o.retryPosition!==undefined){
          const epoch=d.queue.applied(scope);if(!enabled||!epoch||d.now().getTime()-Date.parse(epoch.generatedAt)>=maxAge)throw new AppError('retry_requires_fresh_managed_source');
          d.queue.unblock(scope,d.now().getTime(),o.retryPosition);
        }
      }
      if(o.reconcile){
        if(!d.queue||!d.wb||!scope.account||!scope.warehouse)throw new AppError('reconcile_requires_account_warehouse_reads');
        run.phase='reconcile';d.state.saveRun(run);
        for(let offset=0;;offset+=o.batchSize??1000){
          const positions=d.queue.positions(scope,o.batchSize??1000,offset);if(!positions.length)break;
          const observations=await d.wb.readStocks(scope.warehouse,positions.map(p=>p.chrtId),o.signal);
          run.counts.rows+=positions.length;run.counts.mappedSizes+=observations.length;
          if(o.mode==='normal')d.queue.reconcile(scope,positions,observations,d.now().getTime());
        }
      }else{
        if(o.poll!==false){
          d.state.beginImport(run.id);begun=true;
          try{
            d.onEvent?.({type:'read_start',run});
            try{snapshot=await d.source.read(o.path,o.signal,o.manifestPath);}finally{d.onEvent?.({type:'read_end',run});}
            run.sourceHash=snapshot.hash;run.counts.rows=snapshot.rows;run.counts.barcodes=snapshot.uniqueBarcodes;run.counts.issues=snapshot.issues.length;
            run.source={...sourceInfo(snapshot),outcome:'staging'};run.phase='import';d.state.saveRun(run);
            run.source.outcome=await d.state.saveImport(run.id,snapshot,o.mode,o.signal,scope);imported=true;
            d.onEvent?.({type:'import_published',run});
          }catch(error){
            const code=errorCode(error,o.signal);
            const audit=error instanceof ImportFailure?error.audit:snapshot;const info=error instanceof ImportFailure?error.source:run.source??null;
            await d.state.rejectImport(run.id,code,audit,info);begun=false;
            run.reasons.push(code);run.counts.issues=(audit?.issues.length??0)+(audit?.issues.some(i=>i.code===code)?0:1);
            if(audit){run.counts.rows=audit.rows;run.counts.barcodes=audit.uniqueBarcodes;}
            if(info)run.source={...sourceInfo(info),outcome:code==='interrupted'?'interrupted':'rejected'};
            if(!enabled || o.mode==='dry-run' || o.signal.aborted)throw error;
            snapshot=null;
          }
        }
        const published=d.state.loadPublishedSource(scope);const applied=d.queue?.applied(scope);
        if(!snapshot&&enabled&&published?.manifest&&published.manifest.version!==(applied?.version??0))snapshot=d.state.loadPublishedSnapshot(scope);
        const now=d.now().getTime();
        const sourceFresh=!!snapshot?.manifest && now-Date.parse(snapshot.manifest.generatedAt)<maxAge && Date.parse(snapshot.manifest.generatedAt)<=now;
        const needsPlan=!!snapshot&&(!enabled||o.mode==='dry-run'||!applied||snapshot.manifest!.version>applied.version);
        if(needsPlan && snapshot && (!enabled || o.mode==='dry-run'||sourceFresh)){
          try {
          run.phase='read_catalog';d.state.saveRun(run);let catalog=d.state.loadCatalog();let warehouse=o.warehouseId;
          if(d.wb&&warehouse!==null&&(!enabled||!d.queue!.summary(scope).accountPaused&&d.queue!.summary(scope).cooldownUntil<=now)){
            const warehouses=await d.wb.readWarehouses(o.signal);const selected=warehouses.find(w=>w.id===warehouse);
            if(!selected){run.reasons.push('configured_warehouse_not_found');warehouse=null;}
            else if(enabled&&(selected.deliveryType!==1||selected.isDeleting!==false||selected.isProcessing!==false)){run.reasons.push('warehouse_not_ready');warehouse=null;}
            else{
              checkedWarehouse=true;const age=catalog?now-Date.parse(catalog.fetchedAt):NaN;
              if(!catalog||!Number.isFinite(age)||age<0||age>=o.catalogRefreshMs){catalog=await d.wb.readCatalog(o.signal);await d.state.saveCatalog(catalog,o.signal);}
            }
          }
          const plan=buildPlan(snapshot,catalog,warehouse,[]);
          run.counts.mappedSizes=plan.targets.length;run.counts.plannedPairs=plan.targets.length;run.counts.issues=plan.issues.length;
          run.reasons.push(...plan.reasons);if(plan.issues.length)run.reasons.push('input_quarantine');
          run.diagnosticsRunId=run.id;run.phase='persist';d.state.saveRun(run);await d.state.savePlan(run.id,plan.targets,plan.issues,o.signal);
          if(enabled&&o.mode==='normal'&&catalog&&warehouse!==null&&sourceFresh){
            d.queue!.apply({scope,source:{version:snapshot.manifest!.version,generatedAt:snapshot.manifest!.generatedAt,importId:published?.runId??run.id,planRunId:run.id},
              targets:plan.targets,complete:plan.issues.length===0,now:d.now().getTime()});
            d.onEvent?.({type:'targets_applied',run});
          }
          }catch(error){
            const wbError=typeof error==='object'&&error!==null&&'failure' in error || error instanceof AppError&&/^(invalid_json_response|catalog_|warehouse_schema_mismatch|size_schema_mismatch)/.test(error.code);
            if(!enabled||o.mode==='dry-run'||o.signal.aborted||!wbError)throw error;
            d.queue!.pause(scope.account,failure(error),d.now().getTime());run.reasons.push(errorCode(error));
          }
        }else if(snapshot&&!sourceFresh&&enabled)run.reasons.push('source_expired');
        if(enabled&&o.mode==='normal'){
          const stale=d.queue!.stale(scope,d.now().getTime(),maxAge);if(stale)run.reasons.push('source_expired');
          if(!d.queue!.applied(scope))run.reasons.push('no_managed_snapshot');
        }
      }
      preparing=false;ownsPreparation=false;
      d.onEvent?.({type:'prepared',run});
      if(!run.diagnosticsRunId&&run.source?.outcome!=='rejected'&&run.source?.outcome!=='interrupted'){
        const ref=d.queue?.applied(scope)?.planRunId;if(ref)run.diagnosticsRunId=ref;
      }
      if(run.diagnosticsRunId&&d.state.hasInputIssues(run.diagnosticsRunId)&&!run.reasons.includes('input_quarantine'))run.reasons.push('input_quarantine');
      if(enabled&&o.mode==='normal'&&!o.reconcile&&d.queue!.applied(scope)){
        if(!d.queue!.summary(scope).accountPaused&&!checkedWarehouse){
          const warehouses=await d.wb!.readWarehouses(o.signal);const selected=warehouses.find(w=>w.id===scope.warehouse);
          if(!selected||selected.deliveryType!==1||selected.isDeleting!==false||selected.isProcessing!==false)throw new AppError('warehouse_not_ready');
        }
        run.phase='dispatch';d.state.saveRun(run);
        const dispatch=createDispatcher({queue:d.queue!,reader:d.wb!,sender:d.sender!,now:d.now,createId:d.createId,...(d.random?{random:d.random}:{}),onVerified:()=>d.onEvent?.({type:'batch_verified',run})});
        const counts=await dispatch(scope,o.signal,{batchSize:o.batchSize??1000,concurrency:o.concurrency??4,maxAge,runId:run.id});
        run.counts.accepted=counts.accepted;run.counts.confirmed=counts.confirmed;
      }
      if(d.queue&&scope.account&&scope.warehouse)run.queue=d.queue.summary(scope);
      const pending=run.queue&&(run.queue.ready+run.queue.verify+run.queue.active)>0;
      const blocked=run.queue&&(run.queue.wait_source+run.queue.data_error+run.queue.exhausted)>0||run.queue?.accountPaused;
      run.complete=run.reasons.length===0&&!pending&&!blocked;
      if(o.mode==='dry-run')run.status='preview';
      else if(!enabled&&!o.reconcile){run.status='blocked';run.complete=false;run.reasons.push('wb_writes_blocked_O1_O6');}
      else run.status=pending?'pending':blocked?'partial':run.complete?'completed':'blocked';
    }catch(error){
      const code=errorCode(error,o.signal);if(d.queue&&scope.account)d.queue.pause(scope.account,failure(error),d.now().getTime());
      if(begun&&!imported)await d.state.rejectImport(run.id,code,error instanceof ImportFailure?error.audit:null,error instanceof ImportFailure?error.source:null);
      run.status=code==='interrupted'?'interrupted':['source_missing','source_not_ready','source_changed_during_read','account_paused'].includes(code)?'blocked':'failed';
      if(!run.reasons.includes(code))run.reasons.push(code);run.complete=false;
    }finally{
      if(ownsPreparation)preparing=false;run.finishedAt=d.now().toISOString();run.phase='finished';
      if(d.queue&&scope.account&&scope.warehouse)run.queue=d.queue.summary(scope);
      d.state.saveRun(run);
      d.onEvent?.({type:'finished',run});
    }
    return run;
  };
}
export function runExitCode(run:RunReport):number {return run.status==='failed'?1:run.complete&&(run.status==='preview'||run.status==='completed')?0:2;}
