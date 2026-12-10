import { test } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { rmSync } from 'node:fs';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { resolve } from 'node:path';
import pino from 'pino';
import { createApplication } from '../src/bootstrap.js';
import type { WbSender } from '../src/application/ports.js';
import { ReadOnlyWbClient } from '../src/infrastructure/wb-client.js';
import { WbStockWriter } from '../src/infrastructure/wb-stock-writer.js';
import { RequestSemaphore,RateLimiter } from '../src/infrastructure/wb-http.js';
import { SqliteStore } from '../src/infrastructure/sqlite/store.js';
import { SqliteSyncQueue } from '../src/infrastructure/sqlite/sync-queue.js';
import { runExitCode } from '../src/application/sync-once.js';
import { ROOT } from '../src/infrastructure/config.js';
import { csv,ready,temporary } from './helpers.js';
import { wbHarness } from './wb-helper.js';

const scope={account:'test-account',warehouse:1};
const stocksPath='/api/v3/stocks/1';

test('WB quantity limit keeps source-line diagnostics and only the valid part is sent',async()=>temporary(async root=>{
  const h=await scenario(root);
  h.simulator.setPages([{cards:[{nmID:11,sizes:[{chrtID:101,skus:['00001']},{chrtID:102,skus:['00003']}]}],cursor:{total:1}}]);
  h.source('баркод;остаток\n00001;100001\n00003;4\n');const app=h.open();
  try{
    const run=await app.run('normal','cli');assert.equal(h.simulator.amount(1,102),4);assert.equal(h.simulator.amount(1,101),undefined);
    assert.ok(app.state.listIssues(run.id,100).some(i=>i.code==='wb_quantity_out_of_range'&&i.line===2));
  }finally{await h.cleanup();}
}));

test('higher version generated before the lower WB observation cannot clear an increase hold',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();const app=h.open();
  try{
    await app.run('normal','cli');h.advance(10000);h.simulator.seed(1,101,0);await app.run('normal','cli',{reconcile:true});
    const path=h.source('баркод;остаток\n00001;9\n');ready(path,{version:2,generatedAt:'2026-12-10T00:00:00.005Z'});
    await app.run('normal','cli');assert.equal(h.puts().length,1);assert.equal(app.queue.summary(scope).wait_source,1);
    h.source('баркод;остаток\n00001;9\n');await app.run('normal','cli');assert.equal(h.simulator.amount(1,101),9);
  }finally{await h.cleanup();}
}));

test('a fresh trusted ATP heartbeat may raise stock after a later lower observation despite older confirmation',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();const app=h.open();
  try{
    await app.run('normal','cli');h.simulator.seed(1,101,0);await app.run('normal','cli',{reconcile:true});
    assert.equal(app.queue.summary(scope).wait_source,1);h.source();
    await app.run('normal','cli');assert.equal(h.simulator.amount(1,101),8);assert.equal(h.puts().length,2);
  }finally{await h.cleanup();}
}));

test('historical confirmed zero cannot suppress emergency zero after a newer positive observation',async()=>temporary(async root=>{
  const h=await scenario(root);h.source('баркод;остаток\n00001;0\n');const app=h.open();
  try{
    await app.run('normal','cli');h.simulator.seed(1,101,5);h.source();
    h.simulator.enqueue({method:'PUT',path:stocksPath,ignoreWrite:true});await app.run('normal','cli');
    assert.equal(app.queue.positions(scope,10)[0]?.confirmedAmount,0);assert.equal(app.queue.positions(scope,10)[0]?.observedAmount,5);
    h.advance(3600001);await app.run('normal','cli');assert.equal(h.simulator.amount(1,101),0);
  }finally{await h.cleanup();}
}));

test('unparseable 429 pause stops the account until reviewed, including after restart',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();let app=h.open();
  try{
    h.simulator.enqueue({method:'PUT',path:stocksPath,status:429,headers:{'Retry-After':'999999999999999999'}});
    await app.run('normal','cli');assert.equal(app.queue.summary(scope).accountPaused,true);const count=h.simulator.requests.length;
    await app.close();app=h.open();h.advance(600001);await app.run('normal','cli');
    assert.equal(h.simulator.requests.length,count);
    assert.equal(app.queue.positions(scope,10)[0]?.error,'retry_delay_out_of_range');
  }finally{await h.cleanup();}
}));

test('revision is checked after waiting for quota so a superseded packet never reaches HTTP',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();const app=h.open();
  try{
    await app.run('normal','cli');
    const source={version:2,generatedAt:h.now().toISOString(),importId:'synthetic-guard'};
    app.queue.apply({scope,source,targets:[{warehouseId:1,chrtId:101,amount:4,current:8}],complete:true,now:h.now().getTime()});
    const claims=app.queue.claim(scope,h.now().getTime(),h.now().getTime(),1,randomUUID);assert.equal(claims[0]?.operation,'put');
    let elapsed=0;
    const quota=new RateLimiter(60,1,()=>elapsed,async ms=>{
      app.queue.apply({scope,source:{...source,version:3},targets:[{warehouseId:1,chrtId:101,amount:0,current:8}],complete:true,now:h.now().getTime()});
      elapsed+=ms;
    });
    await quota.acquire(new AbortController().signal);
    const writer=new WbStockWriter(h.config,h.simulator.token,{...h.clientOptions,limits:{content:quota,marketplace:quota}});
    const before=h.puts().length;const result=await writer.putOnce({warehouseId:1,stocks:[{chrtId:101,amount:4}]},new AbortController().signal,()=>app.queue.beginPut(claims,h.now().getTime(),3600000));
    assert.equal(result.error?.code,'superseded');assert.equal(h.puts().length,before);
    app.queue.delivery(claims,result.delivery,result.error,h.now().getTime(),1000);
    assert.equal(app.queue.positions(scope,10)[0]?.amount,0);
  }finally{await h.cleanup();}
}));

test('queue timer retries due work without importing the file again',async()=>temporary(async root=>{
  const h=await scenario(root,{shutdownMs:1000});const path=h.source('баркод;остаток\n00001;0\n');h.simulator.seed(1,101,8);const app=h.open();
  try{
    await app.listen(false);h.simulator.enqueue({method:'PUT',path:stocksPath,status:503});
    await app.run('normal','timer');rmSync(path);h.advance(2000);
    await h.simulator.waitForRequests('PUT',2);
    // Close waits for the already sent readback; it must not cancel away confirmation.
    await app.close();assert.equal(h.simulator.amount(1,101),0);
    const store=new SqliteStore(h.config.dbPath);
    try{assert.deepEqual(store.db.prepare('SELECT count(*) n FROM source_imports').get(),{n:1});assert.equal(new SqliteSyncQueue(store.db).summary(scope).confirmed,1);}finally{store.close();}
  }finally{await h.cleanup();}
}));

test('failed catalog refresh cannot prevent emergency zeros for the established scope',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();const app=h.open();
  try{
    await app.run('normal','cli');h.advance(3600001);h.source('баркод;остаток\n00001;4\n');
    h.simulator.enqueue({method:'POST',path:'/content/v2/get/cards/list',status:503});
    const result=await app.run('normal','cli');assert.equal(h.simulator.amount(1,101),0);
    assert.equal(app.queue.positions(scope,10)[0]?.amount,0);assert.equal(result.complete,false);
    await app.run('normal','cli');assert.equal(h.simulator.amount(1,101),4);
  }finally{await h.cleanup();}
}));

test('database identity prevents accidentally reusing a cached catalog for another account',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();const app=h.open();
  try{
    await app.run('normal','cli');await app.close();
    assert.throws(()=>createApplication({...h.config,accountId:'other-account'},{wb:null,logger:pino({enabled:false})}),/database_account_mismatch/);
    const restarted=h.open();assert.equal((await restarted.run('normal','cli')).status,'completed');assert.equal(h.puts().length,1);
  }finally{await h.cleanup();}
}));
async function scenario(root:string,extra:{batchSize?:number;concurrency?:number;shutdownMs?:number}={}) {
  const h=await wbHarness(root);
  const config={...h.config,readsEnabled:true,writesEnabled:true,accountId:scope.account,shutdownMs:1,...extra};
  let app:ReturnType<typeof createApplication>|undefined;
  const options={...h.clientOptions,maxReadAttempts:1,semaphore:new RequestSemaphore(config.concurrency),
    accountGate:()=>!app||(!app.queue.summary(scope).accountPaused&&app.queue.summary(scope).cooldownUntil<=h.now().getTime()),
    onFailure:(f:import('../src/domain/model.js').WbFailure)=>app?.queue.pause(scope.account,f,h.now().getTime())};
  const reader=new ReadOnlyWbClient(config,h.simulator.token,options);
  const writer=new WbStockWriter(config,h.simulator.token,options);
  const open=(sender:WbSender=writer)=>{app=createApplication(config,{wb:reader,sender,now:h.now,random:()=>0,logger:pino({enabled:false})});return app;};
  let version=0;
  const source=(body='баркод;остаток\n00001;8\n')=>{h.advance(1);const path=csv(root,body);ready(path,{version:++version,generatedAt:h.now().toISOString()});return path;};
  const puts=()=>h.simulator.requests.filter(r=>r.method==='PUT');
  return {...h,config,reader,writer,open,source,puts,cleanup:async()=>{await app?.close();await h.close();}};
}

test('confirmed snapshot and equal fresh heartbeat cause zero extra PUT; dry-run cannot change queue',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();const app=h.open();
  try{
    const first=await app.run('normal','cli');assert.equal(first.status,'completed');assert.equal(first.counts.confirmed,1);assert.equal(h.puts().length,1);
    assert.equal((await app.run('normal','timer')).status,'completed');assert.equal(h.puts().length,1);
    h.source();await app.run('normal','cli');assert.equal(h.puts().length,1);
    const before=app.queue.positions(scope,10);h.source('баркод;остаток\n00001;0\n');
    await app.run('dry-run','cli');assert.deepEqual(app.queue.positions(scope,10),before);assert.equal(h.puts().length,1);
    const html=await app.server.inject('/');assert.match(html.body,/Запись WB включена/);
  }finally{await h.cleanup();}
}));

test('new zero coalesces a leased eight; late response never confirms or resends the old revision',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();const app=h.open();
  try{
    h.simulator.enqueue({method:'PUT',path:stocksPath,apply:true,hold:true});
    const sent=h.simulator.waitForApply();const old=app.run('normal','cli');await sent;
    h.source('баркод;остаток\n00001;0\n');const next=await app.run('normal','timer');assert.equal(next.status,'pending');
    assert.equal(app.queue.positions(scope,10)[0]?.amount,0);assert.equal(h.puts().length,1);
    h.simulator.releaseHeld();await old;
    assert.notEqual(app.queue.positions(scope,10)[0]?.state,'confirmed');
    await app.run('normal','cli');assert.equal(h.simulator.amount(1,101),0);
    assert.deepEqual(h.puts().map(r=>(r.body as {stocks:{amount:number}[]}).stocks[0]?.amount),[8,0]);
    assert.equal(app.queue.positions(scope,10)[0]?.state,'confirmed');
  }finally{await h.cleanup();}
}));

test('restart reads an applied but unrecorded PUT before any resend',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();
  const app=h.open({putOnce:async(...args)=>{await h.writer.putOnce(...args);throw new Error('synthetic_crash_after_apply');}});
  try{
    assert.equal((await app.run('normal','cli')).status,'failed');assert.equal(app.queue.summary(scope).active,1);await app.close();
    const restarted=h.open();assert.equal((await restarted.run('normal','cli')).status,'completed');
    assert.equal(h.puts().length,1);assert.equal(restarted.queue.positions(scope,10)[0]?.state,'confirmed');
  }finally{await h.cleanup();}
}));

test('unknown positive PUT followed by an order waits for source instead of restoring the sold unit',async()=>temporary(async root=>{
  const h=await scenario(root);h.source('баркод;остаток\n00001;1\n');const app=h.open();
  try{
    h.simulator.enqueue({method:'PUT',path:stocksPath,apply:true,drop:true});
    const applied=h.simulator.waitForApply();const run=app.run('normal','cli');await applied;h.simulator.seed(1,101,0);await run;
    assert.equal(app.queue.positions(scope,10)[0]?.state,'wait_source');assert.equal(h.puts().length,1);
    h.advance(10000);await app.run('normal','cli');assert.equal(h.puts().length,1);
    h.source();await app.run('normal','cli');assert.equal(h.puts().length,1); // unresolved old PUT also holds a new increase
  }finally{await h.cleanup();}
}));

test('204 with lower readback is not confirmed and a newer ATP heartbeat may raise it',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();h.simulator.seed(1,101,0);const app=h.open();
  try{
    h.simulator.enqueue({method:'PUT',path:stocksPath,ignoreWrite:true});const first=await app.run('normal','cli');
    assert.equal(first.status,'partial');assert.equal(first.counts.confirmed,0);assert.equal(app.queue.positions(scope,10)[0]?.state,'wait_source');
    await app.run('normal','cli');assert.equal(h.puts().length,1);
    h.source();assert.equal((await app.run('normal','cli')).status,'completed');assert.equal(h.puts().length,2);
  }finally{await h.cleanup();}
}));

test('one bad item is quarantined while an applied good item is verified, not endlessly resent',async()=>temporary(async root=>{
  const h=await scenario(root);
  h.simulator.setPages([{cards:[{nmID:11,sizes:[{chrtID:101,skus:['00001']},{chrtID:102,skus:['00003']}]}],cursor:{total:1}}]);
  h.source('баркод;остаток\n00001;8\n00003;4\n');const app=h.open();
  try{
    h.simulator.enqueue({method:'PUT',path:stocksPath,status:409,apply:true,applyIds:[102],body:[{code:'IncorrectParameter',data:[{chrtId:101}]}]});
    await app.run('normal','cli');
    assert.equal(app.queue.summary(scope).data_error,1);assert.equal(app.queue.summary(scope).confirmed,1);
    for(let i=0;i<4;i++){h.source('баркод;остаток\n00001;8\n00003;4\n');await app.run('normal','cli');}
    assert.equal(h.puts().length,1);
  }finally{await h.cleanup();}
}));

test('429 cooldown and access pause survive restart and block all account work',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();let app=h.open();
  try{
    h.simulator.enqueue({method:'PUT',path:stocksPath,status:429,headers:{'Retry-After':'10'}});
    assert.equal((await app.run('normal','cli')).status,'pending');assert.ok(app.queue.summary(scope).cooldownUntil>h.now().getTime());
    await app.close();app=h.open();const before=h.simulator.requests.length;
    await app.run('normal','cli');assert.equal(h.simulator.requests.length,before);
    h.advance(11000);h.simulator.enqueue({method:'PUT',path:stocksPath,status:403});await app.run('normal','cli');
    assert.equal(app.queue.summary(scope).accountPaused,true);await app.close();app=h.open();const paused=h.simulator.requests.length;
    h.advance(60000);await app.run('normal','cli');assert.equal(h.simulator.requests.length,paused);
    await app.run('normal','cli',{resumeAuth:true});assert.equal(app.queue.summary(scope).confirmed,1);
    assert.deepEqual(app.state.db.prepare('SELECT action FROM sync_actions').all(),[{action:'resume_auth'}]);
  }finally{await h.cleanup();}
}));

test('temporary PUT failures exhaust a bounded budget and equal heartbeats do not reset it',async()=>temporary(async root=>{
  const h=await scenario(root);h.source('баркод;остаток\n00001;0\n');h.simulator.seed(1,101,8);const app=h.open();
  try{
    for(let i=0;i<5;i++)h.simulator.enqueue({method:'PUT',path:stocksPath,status:503});
    for(let i=0;i<7;i++){await app.run('normal','cli');h.advance(61000);}
    assert.equal(h.puts().length,5);assert.equal(app.queue.summary(scope).exhausted,1);
    h.source('баркод;остаток\n00001;0\n');await app.run('normal','cli');assert.equal(h.puts().length,5);
    assert.equal(runExitCode(app.state.listRuns(1)[0]!),2);
  }finally{await h.cleanup();}
}));

test('no source on first start sends nothing; stale episode never puts a sold one back',async()=>temporary(async root=>{
  const h=await scenario(root);const app=h.open();
  try{
    assert.equal((await app.run('normal','cli')).status,'blocked');assert.equal(h.puts().length,0);
    const path=h.source('баркод;остаток\n00001;1\n');await app.run('normal','cli');h.simulator.seed(1,101,0);
    rmSync(path);h.advance(3600001);await app.run('normal','cli');
    assert.equal(h.simulator.amount(1,101),0);assert.ok(h.puts().every(r=>(r.body as {stocks:{amount:number}[]}).stocks.every(s=>s.amount===0)||r===h.puts()[0]));
    const total=h.puts().length;h.advance(60000);await app.run('normal','cli');assert.equal(h.puts().length,total);
    h.source('баркод;остаток\n00001;1\n');await app.run('normal','cli');assert.equal(h.simulator.amount(1,101),1);
  }finally{await h.cleanup();}
}));

test('partial snapshot holds omitted jobs; clean full snapshot zeros only previously managed positions',async()=>temporary(async root=>{
  const h=await scenario(root);
  h.simulator.setPages([{cards:[{nmID:11,sizes:[{chrtID:101,skus:['00001']},{chrtID:102,skus:['00003']},{chrtID:999,skus:['out-of-scope']}]}],cursor:{total:1}}]);
  h.source('баркод;остаток\n00001;8\n00003;4\n');h.simulator.seed(1,999,17);const app=h.open();
  try{
    await app.run('normal','cli');h.source('баркод;остаток\n00001;2\n00003;bad\n');await app.run('normal','cli');
    assert.equal(h.simulator.amount(1,102),4);assert.equal(h.simulator.amount(1,101),2);
    h.source('баркод;остаток\n00001;2\n');await app.run('normal','cli');
    assert.equal(h.simulator.amount(1,102),0);assert.equal(h.simulator.amount(1,999),17);
  }finally{await h.cleanup();}
}));

test('fast pass does not reread confirmed inventory; full reconciliation is separate and never raises a sold quantity',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();const app=h.open();
  try{
    await app.run('normal','cli');const before=h.simulator.requests.length;h.simulator.seed(1,101,0);
    await app.run('normal','cli');assert.ok(h.simulator.requests.slice(before).every(r=>r.path!==stocksPath));assert.equal(h.puts().length,1);
    await app.run('normal','cli',{reconcile:true});assert.equal(app.queue.summary(scope).wait_source,1);
    await app.run('normal','cli');assert.equal(h.puts().length,1);
  }finally{await h.cleanup();}
}));

test('targets and queue publication roll back together on a database error, including 100000-position scope',async()=>temporary(async root=>{
  const store=new SqliteStore(root+'/state.sqlite3');const q=new SqliteSyncQueue(store.db);const now=Date.UTC(2026,11,10);
  const input={scope,source:{version:1,generatedAt:new Date(now).toISOString(),importId:'synthetic'},targets:[{warehouseId:1,current:null,chrtId:101,amount:8}],complete:true,now};
  try{
    q.apply(input);store.db.exec("CREATE TRIGGER reject_target BEFORE INSERT ON sync_positions WHEN NEW.chrt_id=102 BEGIN SELECT RAISE(ABORT,'synthetic_failure'); END;");
    assert.throws(()=>q.apply({...input,source:{...input.source,version:2},targets:[{warehouseId:1,current:null,chrtId:101,amount:0},{warehouseId:1,current:null,chrtId:102,amount:3}]}),/synthetic_failure/);
    assert.equal(q.applied(scope)?.version,1);assert.equal(q.positions(scope,10)[0]?.amount,8);assert.equal(q.summary(scope).verify,1);
    store.db.exec('DROP TRIGGER reject_target');
    q.apply({...input,source:{...input.source,version:2},targets:Array.from({length:100000},(_,i)=>({warehouseId:1,current:null,chrtId:i+1,amount:i%9}))});
    assert.equal(q.summary(scope).verify+q.summary(scope).ready,100000);assert.equal(q.positions(scope,1,99999).length,1);
    // A revision changed while waiting for quota must be refused immediately before HTTP.
    const isolated={account:'guard-account',warehouse:1};q.apply({...input,scope:isolated});
    const claim=q.claim(isolated,now,now,1,randomUUID);q.observe(claim[0]!,{chrtId:101,amount:99},now,0,false);
    const put=q.claim(isolated,now,now,1,randomUUID);assert.equal(put[0]?.operation,'put');
    q.apply({...input,scope:isolated,source:{...input.source,version:2},targets:[{warehouseId:1,current:null,chrtId:101,amount:0}]});
    assert.equal(q.beginPut(put,now,3600000),false);
  }finally{store.close();}
}));

test('hard-killed process resumes durable sending lease by reading the already applied stock',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();
  // The simulator exposes no production transport to the worker.
  const address=h.simulator.address();
  h.simulator.enqueue({method:'PUT',path:stocksPath,apply:true,hold:true});
  const applied=h.simulator.waitForApply();
  const child=spawn(process.execPath,[resolve(ROOT,'dist/tests/queue-crash-worker.js'),root,address],{windowsHide:true,stdio:'ignore'});
  const exited=once(child,'exit');const failed=exited.then(()=>{throw new Error('worker_exited_before_apply');});
  try{
    await Promise.race([applied,failed]);child.kill('SIGKILL');await exited;
    const app=h.open();const result=await app.run('normal','cli');assert.equal(result.status,'completed');
    assert.equal(h.puts().length,1);assert.equal(app.queue.summary(scope).confirmed,1);
    assert.equal((app.state.db.prepare("SELECT delivery FROM sync_attempts WHERE operation='put'").get() as {delivery:string}).delivery,'unknown');
  }finally{if(child.exitCode===null&&child.signalCode===null){child.kill('SIGKILL');await exited;}await h.cleanup();}
}));

test('late server application of unknown eight is corrected to latest zero without restoring an old local goal',async()=>temporary(async root=>{
  const h=await scenario(root);h.source();let app=h.open();
  try{
    h.simulator.seed(1,101,0);h.simulator.enqueue({method:'PUT',path:stocksPath,apply:true,applyAfterRelease:true,hold:true});
    const pending=app.run('normal','cli');await h.simulator.waitForRequests('PUT',1);await app.close();await pending;
    app=h.open();h.source('баркод;остаток\n00001;0\n');await app.run('normal','cli');assert.equal(h.simulator.amount(1,101),0);
    h.simulator.releaseHeld();assert.equal(h.simulator.amount(1,101),8);
    h.advance(10000);await app.run('normal','cli');assert.equal(h.simulator.amount(1,101),0);
    assert.deepEqual(h.puts().map(r=>(r.body as {stocks:{amount:number}[]}).stocks[0]?.amount),[8,0]);
  }finally{await h.cleanup();}
}));

test('shared semaphore limits actual parallel HTTP, while independent positions progress',async()=>temporary(async root=>{
  const h=await scenario(root,{batchSize:1,concurrency:2});
  h.simulator.setPages([{cards:[{nmID:11,sizes:[{chrtID:101,skus:['00001']},{chrtID:102,skus:['00003']},{chrtID:103,skus:['00004']}]}],cursor:{total:1}}]);
  h.source('баркод;остаток\n00001;8\n00003;4\n00004;2\n');const app=h.open();
  try{
    for(let i=0;i<3;i++)h.simulator.enqueue({method:'PUT',path:stocksPath,apply:true,hold:true});
    const run=app.run('normal','cli');await h.simulator.waitForRequests('PUT',2);
    assert.equal(h.puts().length,2);assert.equal(app.queue.summary(scope).active,2);
    h.simulator.releaseHeld();await h.simulator.waitForRequests('PUT',3);assert.equal(h.puts().length,3);
    h.simulator.releaseHeld();h.simulator.releaseHeld();assert.equal((await run).status,'completed');
  }finally{await h.cleanup();}
}));

test('accepted source survives a crash between import publication and target compilation even if file disappears',async()=>temporary(async root=>{
  const h=await scenario(root);const path=h.source();let app=h.open();
  try{
    const original=app.queue.apply.bind(app.queue);app.queue.apply=()=>{throw new Error('synthetic_before_queue_publication');};
    assert.equal((await app.run('normal','cli')).status,'failed');assert.equal(h.puts().length,0);
    app.queue.apply=original;await app.close();rmSync(path);app=h.open();const resumed=await app.run('normal','cli');
    assert.equal(resumed.counts.confirmed,1);assert.equal(h.simulator.amount(1,101),8);
    assert.ok(resumed.reasons.includes('source_missing'));
  }finally{await h.cleanup();}
}));

test('manual retry is audited and refuses stale source; readback absence is never a confirmed zero',async()=>temporary(async root=>{
  const h=await scenario(root);h.source('баркод;остаток\n00001;0\n');const app=h.open();
  try{
    h.simulator.enqueue({method:'PUT',path:stocksPath,ignoreWrite:true});
    await app.run('normal','cli');assert.equal(app.queue.summary(scope).confirmed,0);
    h.advance(3600001);const result=await app.run('normal','cli',{retryPosition:101});assert.equal(result.status,'failed');
    assert.ok(result.reasons.includes('retry_requires_fresh_managed_source'));assert.equal(h.puts().length,1);
  }finally{await h.cleanup();}
}));
