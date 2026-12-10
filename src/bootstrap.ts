import { randomUUID } from 'node:crypto';
import { AsyncLocalStorage } from 'node:async_hooks';
import { setTimeout as delay } from 'node:timers/promises';
import { createSyncOnce } from './application/sync-once.js';
import type { SyncEvent } from './application/sync-once.js';
import type { SourceReader,WbReader,WbSender } from './application/ports.js';
import { AppError,errorCode } from './domain/model.js';
import type { RunMode,RunReport,RunTrigger } from './domain/model.js';
import type { Settings } from './infrastructure/config.js';
import { CsvSource } from './infrastructure/csv-source.js';
import { SqliteStore } from './infrastructure/sqlite/store.js';
import { SqliteSyncQueue } from './infrastructure/sqlite/sync-queue.js';
import { SqliteManagerRead } from './infrastructure/sqlite/manager-read.js';
import { acquireOwnership } from './infrastructure/sqlite/ownership.js';
import { ReadOnlyWbClient } from './infrastructure/wb-client.js';
import { WbStockWriter } from './infrastructure/wb-stock-writer.js';
import { RateLimiter,RequestSemaphore } from './infrastructure/wb-http.js';
import type { WbClientOptions } from './infrastructure/wb-http.js';
import { createLogger,loadToken } from './infrastructure/safety.js';
import { createServer } from './delivery/server.js';
import { checkPrivateAccess } from './infrastructure/private-access.js';
import type { Logger } from 'pino';
import { realClock } from './infrastructure/runtime.js';
import type { RuntimeClock,RuntimeTimer } from './infrastructure/runtime.js';

export function createApplication(settings:Settings,overrides:{source?:SourceReader;wb?:WbReader|null;sender?:WbSender|null;now?:()=>Date;logger?:Logger;random?:()=>number;clock?:RuntimeClock;token?:string;transport?:typeof fetch;onEvent?:(event:SyncEvent)=>void}={}){
  const clock=overrides.clock??realClock;const now=overrides.now??clock.now;
  if(overrides.wb===undefined&&overrides.token===undefined&&settings.readsEnabled&&!checkPrivateAccess(settings.tokenFile).ok)throw new AppError('credential_permissions_invalid');
  const token=overrides.wb===undefined&&settings.readsEnabled?(overrides.token??loadToken(settings.tokenFile)):null;
  const logger=overrides.logger??createLogger();
  const release=acquireOwnership(settings.dbPath);let state:SqliteStore;
  try{state=new SqliteStore(settings.dbPath);state.recoverInterrupted(now().toISOString());}catch(error){release();throw error;}
  const queue=new SqliteSyncQueue(state.db);
  try{if(settings.accountId)queue.bindAccount(settings.accountId);}catch(error){state.close();release();throw error;}
  const scope={account:settings.accountId,warehouse:settings.warehouseId??0};
  const requestContext=new AsyncLocalStorage<{run?:RunReport}>();
  const observeContext=(event:SyncEvent)=>{const context=requestContext.getStore();if(context)context.run=event.run;};
  const options:WbClientOptions={logger,now,maxReadAttempts:1,semaphore:new RequestSemaphore(settings.concurrency),
    clock:clock.monotonic,context:()=>{const run=requestContext.getStore()?.run;return {runId:run?.id??null,sourceVersion:run?.source?.manifest?.version??queue.applied(scope)?.version??null};},
    timeout:ms=>{const controller=new AbortController();const timer=clock.timer(()=>controller.abort(),ms);return {signal:controller.signal,cancel:()=>timer.cancel()};},
    ...(overrides.transport?{transport:overrides.transport}:{}),...(overrides.random?{random:overrides.random}:{}),
    limits:{content:new RateLimiter(Math.min(settings.requestsPerMinute,80),Math.min(settings.burst,5),clock.monotonic,clock.sleep),marketplace:new RateLimiter(settings.requestsPerMinute,settings.burst,clock.monotonic,clock.sleep)},
    accountGate:()=>{const gate=queue.summary(scope);return !gate.accountPaused&&gate.cooldownUntil<=now().getTime();},
    onFailure:f=>queue.pause(settings.accountId,f,now().getTime())};
  const wb=overrides.wb!==undefined?overrides.wb:token?new ReadOnlyWbClient(settings,token,options):null;
  const sender=settings.writesEnabled?(overrides.sender!==undefined?overrides.sender:token?new WbStockWriter(settings,token,options):null):null;
  const manager=new SqliteManagerRead(state,queue,scope,now,!!sender);
  const server=createServer(manager,logger,!!sender);
  const execute=createSyncOnce({source:overrides.source??new CsvSource(now),state,wb,queue,sender,now,createId:randomUUID,...(overrides.random?{random:overrides.random}:{}),onEvent:event=>{observeContext(event);overrides.onEvent?.(event);}});
  const preview=createSyncOnce({source:overrides.source??new CsvSource(now),state,wb,queue,now,createId:randomUUID,onEvent:observeContext});
  let timer:RuntimeTimer|undefined;let workTimer:RuntimeTimer|undefined;
  const current=new Map<Promise<RunReport>,AbortController>();let stopping=false;let closePromise:Promise<void>|undefined;let background=false;let previewing=false;
  function schedule(report?:RunReport){
    if(stopping||!settings.writesEnabled||!sender)return;
    workTimer?.cancel();
    const next=queue.summary(scope).nextAt;if(next===null)return;
    const wait=Math.max(report?.status==='failed'||report?.status==='blocked'?1000:20,next-now().getTime());
    workTimer=clock.timer(()=>{if(background||stopping)return;background=true;void run('normal','timer',{poll:false}).catch(error=>logger.error({event:'queue_error',code:errorCode(error)})).finally(()=>{background=false;});},Math.min(wait,2_147_480_000));
  }
  function run(mode:RunMode,trigger:RunTrigger,extra:{poll?:boolean;reconcile?:boolean;resumeAuth?:boolean;retryPosition?:number}={}):Promise<RunReport>{
    if(stopping)return Promise.reject(new AppError('service_stopping'));
    if(previewing||mode==='dry-run'&&current.size)return Promise.reject(new AppError('sync_already_running'));
    if(mode==='dry-run')previewing=true;
    const controller=new AbortController();
    const promise=requestContext.run({},()=>(mode==='dry-run'?preview:execute)({mode,trigger,path:settings.csvPath,manifestPath:settings.manifestPath,warehouseId:settings.warehouseId,signal:controller.signal,catalogRefreshMs:settings.catalogRefreshMs,
      writesEnabled:settings.writesEnabled,accountId:settings.accountId,sourceMaxAgeMs:settings.sourceMaxAgeMs,batchSize:settings.batchSize,concurrency:settings.concurrency,...extra}))
      .then(result=>{logger.info({event:'run_finished',runId:result.id,status:result.status,counts:result.counts});return result;})
      .finally(()=>{current.delete(promise);if(mode==='dry-run')previewing=false;});
    current.set(promise,controller);void promise.then(report=>{if(trigger==='timer')schedule(report);},()=>undefined);return promise;
  }
  function tick(){if(stopping)return;void run('normal','timer').catch(error=>{if(errorCode(error)!=='sync_already_running')logger.error({event:'timer_error',code:errorCode(error)});});}
  async function listen(withTimer=true):Promise<string>{const address=await server.listen({host:settings.host,port:settings.port});if(withTimer){tick();timer=clock.timer(tick,settings.intervalMs,true);}return address;}
  function stopScheduling(){timer?.cancel();workTimer?.cancel();}
  async function whenIdle(){await Promise.allSettled([...current.keys()]);}
  function close():Promise<void>{
    closePromise??=(async()=>{
      stopping=true;stopScheduling();
      if(current.size){const grace=new AbortController();const pending=Promise.allSettled([...current.keys()]);
        try{const finished=await Promise.race([pending.then(()=>true),delay(settings.shutdownMs,false,{signal:grace.signal})]);if(!finished){for(const c of current.values())c.abort();await Promise.allSettled([...current.keys()]);}}finally{grace.abort();}}
      try{await server.close();}finally{try{state.close();}finally{release();}}
    })();return closePromise;
  }
  return {state,queue,manager,server,run,listen,stopScheduling,whenIdle,close};
}
