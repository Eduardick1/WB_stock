import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { mkdirSync,readFileSync,writeFileSync,existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import os from 'node:os';
import Database from 'better-sqlite3';
import { ROOT } from '../infrastructure/config.js';
import { createWbSimulator } from './wb-simulator.js';
import type { SimRequest } from './wb-simulator.js';
import { generateLoad,publishLoad,contentHash } from './load-data.js';
import { realStamp } from './load-clock.js';
import type { WorkerInput } from './load-worker.js';
import type { ManagerSnapshot,LegacyStatus } from '../domain/manager.js';

type Done={type:'done';code:number;trace:{type:string;realAt:number;logicalAt:number;runId:string;status:string;sourceVersion?:number}[];peakRssKiB:number;queuePeakMs:number;queueRealPeakMs:number;pageBytes:number;pageMs:number;pageRows:number;uiWbRequests:number;logicalAt:number;realAt:number};
export async function runLoadWorker(input:WorkerInput,onMessage?:(message:Record<string,unknown>,child:ReturnType<typeof fork>)=>void):Promise<Done> {
  const path=resolve(input.root,'worker-input.json');writeFileSync(path,JSON.stringify(input));
  return new Promise((resolveDone,reject)=>{
    const child=fork(resolve(ROOT,'dist/src/diagnostics/load-worker.js'),[path],{cwd:ROOT,silent:true,windowsHide:true,env:Object.fromEntries(Object.entries(process.env).filter(([key])=>!(/^(WB_|STOCKS_|STATE_|SYNC_|HTTP_|CATALOG_|SHUTDOWN_|NODE_OPTIONS$)/.test(key))))});
    let done:Done|undefined;let output='';let errors='';let failure:Error|undefined;
    const timeout=setTimeout(()=>{failure=new Error('load_worker_timeout');child.kill();},1800000);
    child.stdout?.on('data',chunk=>{output+=String(chunk);});child.stderr?.on('data',chunk=>{errors+=String(chunk);});
    child.on('message',(raw:unknown)=>{const message=raw as Record<string,unknown>;if(message.type==='done')done=raw as Done;else if(message.type==='error')failure=new Error(String(message.message));onMessage?.(message,child);});
    child.once('error',error=>{failure=error;});
    child.once('exit',(code,signal)=>{clearTimeout(timeout);writeFileSync(resolve(input.root,'worker.stdout.log'),output);writeFileSync(resolve(input.root,'worker.stderr.log'),errors);
      if(failure||!done||code!==0)reject(failure??new Error(`load_worker_exit:${code}:${signal}:${errors}`));else resolveDone(done);
    });
  });
}
function requestCounts(requests:SimRequest[]){return {warehouses:requests.filter(r=>r.path==='/api/v3/warehouses').length,catalog:requests.filter(r=>r.path==='/content/v2/get/cards/list').length,put:requests.filter(r=>r.method==='PUT').length,initial:requests.filter(r=>r.method==='POST'&&r.purpose==='initial').length,verification:requests.filter(r=>r.method==='POST'&&r.purpose==='verification').length,other:requests.filter(r=>!['warehouses','catalog','put','initial','verification'].includes(r.purpose??'')).length};}
function auditRequests(requests:SimRequest[],changes:number,cold:boolean,size:number){
  const counts=requestCounts(requests);const puts=requests.filter(r=>r.method==='PUT');const batches=puts.map(r=>(r.body as {stocks:unknown[]}).stocks.length);
  const ids=puts.flatMap(r=>(r.body as {stocks:{chrtId:number}[]}).stocks.map(s=>s.chrtId));
  assert.equal(ids.length,changes);assert.equal(new Set(ids).size,changes,'unexpected duplicate PUT');
  assert.equal(counts.verification,counts.put);assert.equal(counts.initial,cold?size/1000:0);assert.equal(counts.catalog,cold?size/500+1:0);assert.equal(counts.other,0);
  assert.ok(requests.every(r=>r.authenticated&&r.status!==undefined&&r.status<400));
  const ideal=Math.ceil(changes/1000);const explanations:string[]=[];
  if(counts.put!==ideal){assert.ok(cold&&batches.some(n=>n<1000));explanations.push(`Cold initial observations released changed positions incrementally: ${counts.put} PUT instead of ${ideal}; actual packet sizes ${batches.join(',')}; exactly ${changes} unique changes, no retries.`);}
  if(cold)explanations.push(`${counts.initial} initial stock POST and ${counts.catalog} catalog POST are cold-start reads, separate from ${counts.verification} verification POST.`);
  if(counts.warehouses!==1)explanations.push(`${counts.warehouses} warehouse GET: concurrent scheduled passes validate the configured warehouse; these are not stock reads or writes.`);
  return {counts,putBatchSizes:batches,idealPut:ideal,explanations};
}
async function matrixCase(base:string,size:number,percent:number,clock:'real'|'virtual',entry:'cli'|'timer',cold:boolean,seed:number){
  const id=`${clock}-${entry}-${cold?'cold':'warm'}-${size}-${percent}`;const caseRoot=resolve(base,'cases',id);mkdirSync(caseRoot,{recursive:true});
  if(existsSync(resolve(caseRoot,'result.json'))){const cached=JSON.parse(readFileSync(resolve(caseRoot,'result.json'),'utf8')) as Record<string,unknown>;assert.equal(cached.seed,seed,'load_result_seed_mismatch: choose a new output directory');return cached;}
  // Preserve incomplete attempts; never reuse their accepted versions for a new measurement.
  const root=existsSync(resolve(caseRoot,'state.sqlite3'))?resolve(caseRoot,'attempt-'+Date.now()):caseRoot;mkdirSync(root,{recursive:true});
  const data=generateLoad(size,percent,seed);const simulator=createWbSimulator({pages:data.pages});await simulator.start();
  for(let i=0;i<size;i++)simulator.seed(1,i+1,data.baseline[i]!);
  const csv=resolve(root,'stocks.csv');const inputBase={root,origin:simulator.address(),size,seed};let prep:Done|undefined;
  try{
    if(!cold){
      const epoch=Date.now()-(size/500+1+size/1000+10)*1000;
      publishLoad(csv,data.baselineCsv,size,1,new Date(epoch).toISOString());
      prep=await runLoadWorker({...inputBase,clock:'virtual',entry:'cli',epoch,version:1,armTimer:false});
      writeFileSync(resolve(root,'preparation.json'),JSON.stringify({clock:'virtual',excluded:true,done:prep,requests:simulator.requests}));
      simulator.requests.splice(0);
    }
    const epoch=Date.now();let publishedReal=0;let publishedLogical=epoch;let requestStart=0;
    if(cold||entry==='cli'){publishLoad(csv,data.targetCsv,size,cold?1:2,new Date(epoch).toISOString());publishedReal=realStamp();}
    const worker=await runLoadWorker({...inputBase,clock,entry,epoch,version:cold?1:2,armTimer:!cold&&entry==='timer'},(message,child)=>{
      if(message.type==='readyForFile'){
        publishedLogical=Number(message.logicalAt);publishLoad(csv,data.targetCsv,size,2,new Date(publishedLogical).toISOString());
        requestStart=simulator.requests.length;publishedReal=realStamp();child.send({type:'published'});
      }
    });
    const requests=simulator.requests.slice(requestStart);const checked=auditRequests(requests,data.changed.length,cold,size);
    const db=new Database(resolve(root,'state.sqlite3'),{readonly:true});
    let positions:number;let currentMatches:number;let accepted:number;
    try{
      const rows=db.prepare('SELECT chrt_id,amount,state,source_version,observed_amount FROM sync_positions WHERE account=? AND warehouse=1 ORDER BY chrt_id').all('load-account') as {chrt_id:number;amount:number;state:string;source_version:number;observed_amount:number}[];
      positions=rows.length;assert.equal(positions,size);
      for(let i=0;i<size;i++){const row=rows[i]!;assert.equal(row.chrt_id,i+1);assert.equal(row.amount,data.target[i]);assert.equal(row.observed_amount,data.target[i]);assert.equal(row.state,'confirmed');assert.equal(row.source_version,cold?1:2);assert.equal(simulator.amount(1,i+1),data.target[i]);}
      currentMatches=(db.prepare("SELECT count(DISTINCT a.position_id) n FROM sync_attempts a JOIN sync_positions p ON p.id=a.position_id WHERE a.source_version=? AND a.verification='matched' AND a.match_kind='confirmed_change'").get(cold?1:2) as {n:number}).n;
      accepted=(db.prepare("SELECT count(DISTINCT position_id) n FROM sync_attempts WHERE operation='put' AND delivery='accepted' AND source_version=?").get(cold?1:2) as {n:number}).n;
      assert.equal(accepted,data.changed.length);assert.equal(currentMatches,data.changed.length);
    }finally{db.close();}
    const manager=JSON.parse(readFileSync(resolve(root,'manager.json'),'utf8')) as ManagerSnapshot;const status=JSON.parse(readFileSync(resolve(root,'status.json'),'utf8')) as LegacyStatus;
    assert.equal(manager.positions.total,size);assert.equal(manager.queue.confirmed,size);assert.deepEqual(manager.queue,status.queue);assert.equal(manager.pending.count,0);assert.equal(manager.errors.total,0);assert.ok(worker.pageRows<=50);assert.equal(worker.uiWbRequests,0);
    for(const position of manager.positions.items){assert.equal(position.amount,data.target[position.chrtId-1]);assert.equal(position.observedAmount,position.amount);assert.equal(position.state,'confirmed');}
    const imported=worker.trace.find(e=>e.type==='import_published'&&e.sourceVersion===(cold?1:2));
    const start=worker.trace.find(e=>e.type==='read_start'&&e.runId===imported?.runId);
    const trace=worker.trace.filter(e=>e.realAt>=publishedReal);const settled=trace.find(e=>e.type==='finished'&&e.status==='completed'&&e.sourceVersion===(cold?1:2));
    assert.ok(start&&imported&&settled,'missing phase timing');
    assert.ok(start.realAt>=publishedReal&&settled.realAt>=imported.realAt,'invalid phase ordering');
    const confirmation=[...trace].reverse().find(e=>e.type==='batch_verified'&&e.realAt<=settled.realAt);
    const result={id,size,percent,changed:data.changed.length,clock,entry,cold,seed,artifacts:root,passed:true,code:worker.code,baselineHash:contentHash(data.baselineCsv),targetHash:contentHash(data.targetCsv),
      confirmationPoint:data.changed.length?'last_readback_transaction_committed':cold?'completed_baseline_read_upper_bound':'no_new_observation',
      real:{importMs:imported.realAt-start.realAt,discoveryMs:start.realAt-publishedReal,settledMs:settled.realAt-publishedReal,confirmationMs:!cold&&!data.changed.length?null:(confirmation??settled).realAt-publishedReal,peakQueueAgeMs:worker.queueRealPeakMs},
      logical:{importMs:imported.logicalAt-start.logicalAt,discoveryMs:start.logicalAt-publishedLogical,settledMs:settled.logicalAt-publishedLogical,confirmationMs:!cold&&!data.changed.length?null:(confirmation??settled).logicalAt-publishedLogical,peakQueueAgeMs:worker.queuePeakMs},
      peakRssKiB:worker.peakRssKiB,positions,accepted,confirmedChanges:currentMatches,manager:{latestAttempt:manager.latestAttempt?.status,metrics:manager.metrics,queue:manager.queue,pageBytes:worker.pageBytes,pageMs:worker.pageMs,domPositions:worker.pageRows,additionalWbRequests:worker.uiWbRequests},...checked,preparationClock:cold?null:'virtual',trace};
    writeFileSync(resolve(root,'requests.json'),JSON.stringify(requests));writeFileSync(resolve(root,'result.json'),JSON.stringify(result,null,2));writeFileSync(resolve(caseRoot,'result.json'),JSON.stringify(result,null,2));return result;
  }finally{await simulator.close();}
}
export async function checkLoad(){
  const {values}=parseArgs({options:{seed:{type:'string',default:'20261210'},clock:{type:'string',default:'both'},entry:{type:'string',default:'both'},starts:{type:'string',default:'both'},sizes:{type:'string',default:'3000,10000,100000'},changes:{type:'string',default:'0,1,100'},out:{type:'string',default:'.local/evidence/load'},'matrix-only':{type:'boolean'},'failures-only':{type:'boolean'}}});
  if(!['real','virtual','both'].includes(values.clock)||!['cli','timer','both'].includes(values.entry)||!['cold','warm','both'].includes(values.starts))throw new Error('invalid_load_mode');
  const out=resolve(values.out);mkdirSync(out,{recursive:true});const db=new Database(':memory:');const sqlite=db.prepare('SELECT sqlite_version() version').get();db.close();
  const environment={at:new Date().toISOString(),node:process.version,npm:process.env['npm_config_user_agent']??null,driver:JSON.parse(readFileSync(resolve(ROOT,'node_modules/better-sqlite3/package.json'),'utf8')).version as string,platform:os.platform(),release:os.release(),arch:os.arch(),cpu:os.cpus()[0]?.model,logicalCpus:os.availableParallelism(),ramBytes:os.totalmem(),sqlite,argv:process.argv.slice(2),profile:{requestsPerMinute:60,burst:1,concurrency:4,batchSize:1000,intervalSeconds:60,catalogTtlSeconds:600,sizesPerCard:5},preparation:'Warm baseline uses an excluded virtual-clock CLI pass through real HTTP and SQLite; measured real runs use native waits.'};
  writeFileSync(resolve(out,'invocation-'+Date.now()+'.json'),JSON.stringify(environment,null,2));
  writeFileSync(resolve(out,'environment.json'),JSON.stringify(environment,null,2));const results:Record<string,unknown>[]=[];
  if(!values['failures-only'])for(const clock of values.clock==='both'?['virtual','real'] as const:[values.clock as 'virtual'|'real'])for(const entry of values.entry==='both'?['cli','timer'] as const:[values.entry as 'cli'|'timer'])for(const size of values.sizes.split(',').map(Number))for(const cold of values.starts==='both'?[true,false]:[values.starts==='cold'])for(const percent of values.changes.split(',').map(Number)){
    const result=await matrixCase(out,size,percent,clock,entry,cold,Number(values.seed));results.push(result);writeFileSync(resolve(out,'results.json'),JSON.stringify(results,null,2));console.log(JSON.stringify({id:result.id,passed:result.passed,real:result.real,counts:result.counts}));
  }
  if(!values['matrix-only']){const {runFailureSuite}=await import('./load-failure-suite.js');await runFailureSuite(out,Number(values.seed),values.clock as 'real'|'virtual'|'both');}
  console.log(JSON.stringify({status:'ok',matrix:results.length,out}));
}
if(import.meta.main)checkLoad().catch(error=>{console.error(error);process.exitCode=1;});
