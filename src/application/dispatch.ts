import { abortIfNeeded, errorCode } from '../domain/model.js';
import type { Observation, WbFailure } from '../domain/model.js';
import type { QueueClaim, SyncQueue, SyncScope } from '../domain/sync.js';
import type { WbReader, WbSender } from './ports.js';

function failure(error:unknown):WbFailure {
  // IO failures carry a safe structured failure; no raw transport errors cross this port.
  if(typeof error==='object'&&error!==null&&'failure' in error)return (error as {failure:WbFailure}).failure;
  return {code:errorCode(error),kind:'protocol'};
}
export function createDispatcher(deps:{queue:SyncQueue;reader:WbReader;sender:WbSender;now:()=>Date;createId:()=>string;random?:()=>number;onVerified?:()=>void}){
  return async(scope:SyncScope,signal:AbortSignal,options:{batchSize:number;concurrency:number;maxAge:number;runId?:string})=>{
    const cutoff=deps.now().getTime();const accepted=new Set<number>();const confirmed=new Set<number>();
    const delay=(attempt:number)=>Math.min(30000,1000*2**Math.min(attempt,5))+Math.floor((deps.random??Math.random)()*250);
    async function observe(claims:QueueClaim[],afterPut:boolean){
      let values:Observation[];
      try {values=await deps.reader.readStocks(scope.warehouse,claims.map(c=>c.chrtId),signal);}
      catch(error){deps.queue.readFailed(claims,failure(error),deps.now().getTime(),delay(Math.max(...claims.map(c=>c.probes))));return;}
      const map=new Map(values.map(v=>[v.chrtId,v]));
      for(const id of deps.queue.observeBatch(claims.map(claim=>({claim,value:map.get(claim.chrtId),delay:delay(claim.probes)})),deps.now().getTime(),afterPut))confirmed.add(id);
      if(afterPut)deps.onVerified?.();
    }
    const workers=Array.from({length:options.concurrency},async()=>{
      for(;;){
        abortIfNeeded(signal);const now=deps.now().getTime();deps.queue.stale(scope,now,options.maxAge);
        const claims=deps.queue.claim(scope,now,cutoff,options.batchSize,deps.createId,options.runId);if(!claims.length)return;
        if(claims[0]?.operation==='read'){await observe(claims,false);continue;}
        const result=await deps.sender.putOnce({warehouseId:scope.warehouse,stocks:claims.map(c=>({chrtId:c.chrtId,amount:c.amount}))},signal,()=>deps.queue.beginPut(claims,deps.now().getTime(),options.maxAge));
        if(result.delivery==='rejected'&&result.error?.kind==='data'&&result.error.affectedIds?.length){
          const affected=new Set(result.error.affectedIds);const bad=claims.filter(c=>affected.has(c.chrtId));const other=claims.filter(c=>!affected.has(c.chrtId));
          deps.queue.delivery(bad,'rejected',result.error,deps.now().getTime(),delay(0));
          if(other.length){deps.queue.delivery(other,'unknown',result.error,deps.now().getTime(),delay(0));await observe(other,true);}
          continue;
        }
        deps.queue.delivery(claims,result.delivery,result.error,deps.now().getTime(),delay(Math.max(...claims.map(c=>c.writes))));
        if(result.delivery==='accepted')for(const c of claims)accepted.add(c.chrtId);
        if(result.delivery==='accepted'||result.delivery==='unknown')await observe(claims,true);
      }
    });
    const results=await Promise.allSettled(workers);const rejected=results.find(r=>r.status==='rejected');if(rejected?.status==='rejected')throw rejected.reason;
    return {accepted:accepted.size,confirmed:confirmed.size};
  };
}
