import assert from 'node:assert/strict';
import { mkdirSync,readFileSync,writeFileSync,existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import type { ChildProcess } from 'node:child_process';
import Database from 'better-sqlite3';
import pino from 'pino';
import { createApplication } from '../bootstrap.js';
import { loadSettings,API_URLS } from '../infrastructure/config.js';
import { realClock } from '../infrastructure/runtime.js';
import { createWbSimulator,SIMULATOR_TOKEN } from './wb-simulator.js';
import { LoadClock,realStamp } from './load-clock.js';
import { publishLoad,publishLoadSafely,generateLoad,seededRandom } from './load-data.js';
import { runLoadWorker } from './check-load.js';
import type { WorkerInput } from './load-worker.js';
import type { SyncEvent } from '../application/sync-once.js';
import type { ManagerSnapshot } from '../domain/manager.js';

const header='баркод;остаток\n';
const scope={account:'load-account',warehouse:1};
async function waitUntil(predicate:()=>boolean,ms=90000){const end=realStamp()+ms;while(!predicate()){if(realStamp()>end)throw new Error('fault_wait_timeout');await delay(5);}}
async function context(root:string,mode:'real'|'virtual',seed:number){
  mkdirSync(root,{recursive:true});const sim=createWbSimulator();await sim.start();
  const virtual=mode==='virtual'?new LoadClock(Date.now()):undefined;const clock=virtual??realClock;const pumping=virtual?.pump();
  const active=new Set<string>();const trace:Record<string,unknown>[]=[];let app:ReturnType<typeof createApplication>;let address='';let requestId=0;
  const now=clock.now;const file=resolve(root,'stocks.csv');
  const config=loadSettings({root,envFile:false,environ:{STOCKS_CSV_PATH:file,STATE_DB_PATH:resolve(root,'state.sqlite3'),WB_ACCOUNT_ID:scope.account,WB_WAREHOUSE_ID:'1',WB_READS_ENABLED:'true',WB_WRITES_ENABLED:'true',HTTP_PORT:'0',SYNC_INTERVAL_SECONDS:'1',SHUTDOWN_TIMEOUT_MS:'1'}});
  function event(e:SyncEvent){if(!active.has(e.run.id)){active.add(e.run.id);if(virtual)virtual.active++;}if(e.type==='read_start'&&virtual)virtual.io++;if(e.type==='read_end'&&virtual)virtual.io--;
    trace.push({type:e.type,runId:e.run.id,logicalAt:now().getTime(),realAt:realStamp(),status:e.run.status,sourceVersion:e.run.source?.manifest?.version});if(e.type==='finished'){active.delete(e.run.id);if(virtual)virtual.active--;}}
  const open=async(warehouse=1,path=file,timer=false)=>{
    app=createApplication({...config,warehouseId:warehouse,csvPath:path,manifestPath:path+'.ready.json'},{clock,token:SIMULATOR_TOKEN,logger:pino({enabled:false}),random:seededRandom(seed),onEvent:event,
      transport:async(input,init)=>{if(typeof input!=='string')throw new Error('fault_url');const url=new URL(input);assert.ok(Object.values(API_URLS).includes(url.origin));
        const purpose=init?.method==='PUT'?'put':url.pathname.includes('/stocks/')?'stock-read':url.pathname.includes('/cards/')?'catalog':'warehouses';
        if(virtual)virtual.io++;try{return await fetch(sim.address()+url.pathname,{...init,headers:{...init?.headers,'x-simulator-time':String(now().getTime()),'x-simulator-purpose':purpose,'x-simulator-request-id':String(++requestId)}});}finally{if(virtual)virtual.io--;}}
    });address=await app.listen(timer);return app;
  };
  await open();
  const source=(amount:number,version:number,path=file)=>publishLoad(path,header+'00001;'+amount+'\n',1,version,now().toISOString());
  async function snapshot(){
    const before=sim.requests.length;const manager=await(await fetch(address+'/api/manager')).json() as ManagerSnapshot;const status=await(await fetch(address+'/api/status')).json() as {queue:unknown};const html=await(await fetch(address+'/')).text();
    assert.deepEqual(manager.queue,status.queue);assert.equal(sim.requests.length,before,'page initiated WB IO');assert.ok((html.match(/data-position-row/g)??[]).length<=50);
    writeFileSync(resolve(root,'manager.json'),JSON.stringify(manager));writeFileSync(resolve(root,'manager.html'),html);return manager;
  }
  return {sim,clock,virtual,now,file,source,open,get app(){return app;},snapshot,trace,
    close:async()=>{try{await app.close();}finally{virtual?.stop();await pumping;writeFileSync(resolve(root,'requests.json'),JSON.stringify(sim.requests));writeFileSync(resolve(root,'trace.json'),JSON.stringify(trace));await sim.close();}}};
}
async function warehouse(root:string,mode:'real'|'virtual',seed:number){const c=await context(root,mode,seed);
  try{
    c.source(8,1);await c.app.run('normal','cli');await c.app.close();const second=resolve(root,'warehouse-2.csv');await c.open(2,second);const before=c.sim.requests.length;
    const missing=await c.app.run('normal','cli');assert.equal(missing.status,'blocked');assert.equal(c.sim.requests.length,before);assert.equal(c.sim.amount(2,101),undefined);
    c.source(3,1,second);assert.equal((await c.app.run('normal','cli')).complete,true);assert.equal(c.sim.amount(1,101),8);assert.equal(c.sim.amount(2,101),3);const m=await c.snapshot();assert.equal(m.positions.items[0]?.amount,3);
    return {missingStatus:missing.status,missingWbRequests:0,warehouse1:8,warehouse2:3,independentVersion:1,manager:m.queue};
  }finally{await c.close();}}
async function sale(root:string,mode:'real'|'virtual',seed:number){const c=await context(root,mode,seed);
  try{
    c.source(8,1);c.sim.seed(1,101,0);c.sim.enqueue({method:'PUT',path:'/api/v3/stocks/1',apply:true,hold:true});
    const run=c.app.run('normal','cli');await waitUntil(()=>c.sim.amount(1,101)===8);c.sim.seed(1,101,0);c.sim.releaseHeld();const first=await run;
    const puts=c.sim.requests.filter(r=>r.method==='PUT').length;await c.app.run('normal','cli');assert.equal(c.sim.requests.filter(r=>r.method==='PUT').length,puts);
    const m=await c.snapshot();assert.equal(c.sim.amount(1,101),0);assert.equal(m.queue.wait_source,1);assert.equal(m.positions.items[0]?.observedAmount,0);assert.equal(first.counts.accepted,1);assert.equal(first.counts.confirmed,0);
    return {simulatorAmount:0,target:8,observed:0,state:'wait_source',accepted:first.counts.accepted,confirmed:first.counts.confirmed,puts,reason:'sale after accepted PUT: target and observation intentionally differ; old source cannot restore stock'};
  }finally{await c.close();}}
async function rateLimits(root:string,mode:'real'|'virtual',seed:number){const c=await context(root,mode,seed);
  try{
    c.source(8,1);c.sim.seed(1,101,0);for(const seconds of [3,5,7])c.sim.enqueue({method:'PUT',path:'/api/v3/stocks/1',status:429,headers:{'Retry-After':String(seconds)}});
    const statuses:string[]=[];let restartBlockedRequests=-1;
    for(let i=0;i<4;i++){
      const result=await c.app.run('normal','cli');statuses.push(result.status);
      if(i===0){await c.app.close();await c.open();const before=c.sim.requests.length;await c.app.run('normal','cli');restartBlockedRequests=c.sim.requests.length-before;assert.equal(restartBlockedRequests,0);}
      if(!result.complete){const summary=c.app.queue.summary(scope);const wait=Math.max(0,(summary.nextAt??summary.cooldownUntil)-c.now().getTime())+1;await c.clock.sleep(wait,new AbortController().signal);}
    }
    const puts=c.sim.requests.filter(r=>r.method==='PUT');assert.equal(puts.length,4);assert.deepEqual(puts.map(r=>r.status),[429,429,429,204]);
    for(let i=0;i<3;i++)assert.ok(puts[i+1]!.logicalAt!-puts[i]!.logicalAt!>=[3000,5000,7000][i]!);
    const m=await c.snapshot();assert.equal(m.queue.confirmed,1);assert.equal(c.sim.amount(1,101),8);
    return {statuses,putStatuses:puts.map(r=>r.status),putLogicalAt:puts.map(r=>r.logicalAt),restartBlockedRequests,confirmed:1};
  }finally{await c.close();}}
async function freshDuringRetry(root:string,mode:'real'|'virtual',seed:number){const c=await context(root,mode,seed);
  try{
    await c.app.close();c.source(8,1);c.sim.seed(1,101,0);c.sim.enqueue({method:'PUT',path:'/api/v3/stocks/1',status:429,headers:{'Retry-After':'5'}});await c.open(1,c.file,true);
    await waitUntil(()=>c.app.queue.summary(scope).cooldownUntil>c.now().getTime());if(c.virtual)c.virtual.externalWait=true;
    await publishLoadSafely(c.file,header+'00001;0\n',1,2,c.now().toISOString());const published=c.now().getTime();if(c.virtual)c.virtual.externalWait=false;
    await waitUntil(()=>c.app.queue.applied(scope)?.version===2&&c.app.queue.summary(scope).confirmed===1);
    if(c.virtual)c.virtual.externalWait=true;const m=await c.snapshot();const puts=c.sim.requests.filter(r=>r.method==='PUT');
    assert.equal(c.sim.amount(1,101),0);assert.equal(m.positions.items[0]?.amount,0);assert.ok(puts.slice(1).every(r=>(r.body as {stocks:{amount:number}[]}).stocks.every(s=>s.amount===0)));
    return {published,putAmounts:puts.map(r=>(r.body as {stocks:{amount:number}[]}).stocks.map(s=>s.amount)),putStatuses:puts.map(r=>r.status),version:m.appliedSource?.version,queue:m.queue};
  }finally{await c.close();}}
async function overlappingTimer(root:string,mode:'real'|'virtual',seed:number){const c=await context(root,mode,seed);
  try{
    await c.app.close();c.source(8,1);c.sim.seed(1,101,0);c.sim.enqueue({method:'PUT',path:'/api/v3/stocks/1',apply:true,hold:true});await c.open(1,c.file,true);
    await waitUntil(()=>c.sim.amount(1,101)===8);if(c.virtual)c.virtual.externalWait=true;await publishLoadSafely(c.file,header+'00001;0\n',1,2,c.now().toISOString());if(c.virtual)c.virtual.externalWait=false;
    // The scripted held response is excluded from active IO while the polling deadline advances.
    if(c.virtual){c.virtual.io--;await c.clock.sleep(1000,new AbortController().signal);}
    await waitUntil(()=>c.app.queue.applied(scope)?.version===2);if(c.virtual)c.virtual.io++;c.sim.releaseHeld();
    await waitUntil(()=>c.app.queue.summary(scope).confirmed===1&&c.sim.amount(1,101)===0);if(c.virtual)c.virtual.externalWait=true;
    const m=await c.snapshot();const amounts=c.sim.requests.filter(r=>r.method==='PUT').map(r=>(r.body as {stocks:{amount:number}[]}).stocks[0]!.amount);assert.deepEqual(amounts,[8,0]);
    return {putAmounts:amounts,finalAmount:0,sourceVersion:m.appliedSource?.version,queue:m.queue,intervalSeconds:1};
  }finally{await c.close();}}
async function crash(root:string,mode:'real'|'virtual',seed:number,afterApply:boolean){
  mkdirSync(root,{recursive:true});const data=generateLoad(3000,100,seed);const sim=createWbSimulator({pages:data.pages});await sim.start();
  for(let i=0;i<3000;i++)sim.seed(1,i+1,data.baseline[i]!);
  const body=header+data.baseline.map((_,i)=>String(i+1).padStart(13,'0')+';0').join('\n')+'\n';const epoch=Date.now();publishLoad(resolve(root,'stocks.csv'),body,3000,1,new Date(epoch).toISOString());
  let child:ChildProcess|undefined;
  const input:WorkerInput={root,origin:sim.address(),size:3000,seed,clock:mode,entry:'cli',epoch,version:1,armTimer:false,concurrency:1,pauseAfterBatch:!afterApply};
  if(afterApply)sim.enqueue({method:'PUT',path:'/api/v3/stocks/1',apply:true,hold:true});
  try{
    let barrier=false;const first=runLoadWorker(input,(m,process)=>{child=process;if(m.type==='barrier'){barrier=true;process.kill();}}).then(()=>null,error=>String(error));
    if(afterApply){await waitUntil(()=>sim.amount(1,1)===0);assert.ok(child);child.kill();}
    const failure=await first;assert.ok(failure?.includes('load_worker_exit'));if(!afterApply)assert.ok(barrier);
    const db=new Database(resolve(root,'state.sqlite3'),{readonly:true});const before={confirmed:(db.prepare("SELECT count(*) n FROM sync_positions WHERE state='confirmed'").get() as {n:number}).n,sending:(db.prepare("SELECT count(*) n FROM sync_attempts WHERE delivery='sending'").get() as {n:number}).n};db.close();
    if(!afterApply)assert.equal(before.confirmed,1000);else assert.equal(before.sending,1000);
    writeFileSync(resolve(root,'crash-before.json'),JSON.stringify({mode,afterApply,before,failure,input,requests:sim.requests}));
    const resumeEpoch=mode==='virtual'?Math.max(Date.now(),...sim.requests.map(r=>r.logicalAt??0))+1:Date.now();
    const done=await runLoadWorker({...input,epoch:resumeEpoch,pauseAfterBatch:false});
    const puts=sim.requests.filter(r=>r.method==='PUT');assert.equal(puts.length,3);const ids=puts.flatMap(r=>(r.body as {stocks:{chrtId:number}[]}).stocks.map(s=>s.chrtId));assert.equal(new Set(ids).size,3000);assert.equal(ids.length,3000);
    for(let i=1;i<=3000;i++)assert.equal(sim.amount(1,i),0);
    const m=JSON.parse(readFileSync(resolve(root,'manager.json'),'utf8')) as ManagerSnapshot;assert.equal(m.queue.confirmed,3000);
    writeFileSync(resolve(root,'requests.json'),JSON.stringify(sim.requests));
    return {before,after:m.queue,putCount:3,putBatchSizes:puts.map(r=>(r.body as {stocks:unknown[]}).stocks.length),resumePeakRssKiB:done.peakRssKiB,concurrency:1};
  }finally{await sim.close();}}
async function competingCli(root:string,mode:'real'|'virtual',seed:number){
  mkdirSync(root,{recursive:true});const sim=createWbSimulator();await sim.start();const epoch=Date.now();publishLoad(resolve(root,'stocks.csv'),header+'00001;8\n',1,1,new Date(epoch).toISOString());sim.seed(1,101,0);sim.enqueue({method:'PUT',path:'/api/v3/stocks/1',apply:true,hold:true});
  const input:WorkerInput={root,origin:sim.address(),clock:mode,entry:'cli',epoch,size:1,seed,version:1,armTimer:false};
  try{
    const first=runLoadWorker(input);await waitUntil(()=>sim.amount(1,101)===8);const before=sim.requests.length;
    const second=await runLoadWorker(input).then(()=>null,error=>String(error));assert.ok(second?.includes('state_in_use_or_unavailable'));assert.equal(sim.requests.length,before);
    sim.releaseHeld();await first;writeFileSync(resolve(root,'requests.json'),JSON.stringify(sim.requests));return {secondError:'state_in_use_or_unavailable',secondWbRequests:0,finalAmount:sim.amount(1,101)};
  }finally{await sim.close();}}
export async function runFailureSuite(out:string,seed:number,clock:'real'|'virtual'|'both'):Promise<void>{
  const results:Record<string,unknown>[]=[];
  for(const mode of clock==='both'?['virtual','real'] as const:[clock]){
    const scenarios:[string,(root:string,mode:'real'|'virtual',seed:number)=>Promise<unknown>][]=[['warehouses',warehouse],['sale-after-put',sale],['series-429',rateLimits],['fresh-during-retry',freshDuringRetry],['overlapping-timer',overlappingTimer],['competing-cli',competingCli],['restart-between-batches',(r,m,s)=>crash(r,m,s,false)],['restart-after-apply',(r,m,s)=>crash(r,m,s,true)]];
    for(const [name,run] of scenarios){const base=resolve(out,'failures',mode+'-'+name);mkdirSync(base,{recursive:true});
      if(existsSync(resolve(base,'result.json'))){const cached=JSON.parse(readFileSync(resolve(base,'result.json'),'utf8')) as Record<string,unknown>;if(cached.seed===seed&&cached.passed===true){results.push(cached);continue;}}
      const root=existsSync(resolve(base,'state.sqlite3'))?resolve(base,'attempt-'+Date.now()):base;mkdirSync(root,{recursive:true});const start=realStamp();
      try{const detail=await run(root,mode,seed);const result={id:mode+'-'+name,seed,artifacts:root,passed:true,realMs:realStamp()-start,detail};results.push(result);writeFileSync(resolve(root,'result.json'),JSON.stringify(result,null,2));writeFileSync(resolve(base,'result.json'),JSON.stringify(result,null,2));console.log(JSON.stringify(result));}
      catch(error){writeFileSync(resolve(root,'failure.json'),JSON.stringify({message:error instanceof Error?error.message:String(error),stack:error instanceof Error?error.stack:null}));throw error;}
      finally{writeFileSync(resolve(out,'failures.json'),JSON.stringify(results,null,2));}
    }
  }
}
