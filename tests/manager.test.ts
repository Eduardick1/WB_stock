import { test } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync,mkdirSync,writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import pino from 'pino';
import { createApplication } from '../src/bootstrap.js';
import { defaultManagerQuery } from '../src/domain/manager.js';
import type { ManagerSnapshot } from '../src/domain/manager.js';
import type { RunReport,Target } from '../src/domain/model.js';
import { SqliteStore } from '../src/infrastructure/sqlite/store.js';
import { SqliteSyncQueue } from '../src/infrastructure/sqlite/sync-queue.js';
import { MIGRATIONS } from '../src/infrastructure/sqlite/migrate.js';
import { RequestSemaphore } from '../src/infrastructure/wb-http.js';
import { ReadOnlyWbClient } from '../src/infrastructure/wb-client.js';
import { WbStockWriter } from '../src/infrastructure/wb-stock-writer.js';
import { createServer } from '../src/delivery/server.js';
import { SqliteManagerRead } from '../src/infrastructure/sqlite/manager-read.js';
import { managerFixtureScope as scope,managerFixtureTime as now,seedManagerFixture } from '../src/diagnostics/manager-fixture.js';
import { temporary,settings,csv,ready,running } from './helpers.js';
import { wbHarness } from './wb-helper.js';

const silent=()=>pino({enabled:false});

test('published but unapplied source never hides the age of the version controlling targets',async()=>temporary(async root=>{
 const h=await online(root);h.source();const app=h.open();
 try{
  await app.run('normal','cli');h.advance(700000);h.source('баркод;остаток\n00001;5\n');
  h.simulator.enqueue({method:'POST',path:'/content/v2/get/cards/list',status:503});await app.run('normal','cli');
  const m=await get(app);assert.equal(m.publishedSource?.manifest?.version,2);assert.equal(m.appliedSource?.version,1);assert.ok(m.sourceAgeMs!>=700000);
  const html=await app.server.inject('/');assert.match(html.body,/Опубликована версия 2/);assert.match(html.body,/Используемая версия: 1/);
 }finally{await h.cleanup();}
}));

test('late obsolete match cannot count as a confirmed change or close a newer zero',async()=>temporary(async root=>{
 const h=await online(root);h.source('баркод;остаток\n00001;8\n');const app=h.open();
 try{
  h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',apply:true,hold:true});const applied=h.simulator.waitForApply();const old=app.run('normal','cli');await applied;
  h.source('баркод;остаток\n00001;0\n');const head=await app.run('normal','timer');const since=(await get(app)).zero.oldestSince;
  h.simulator.releaseHeld();const obsolete=await old;
  const m=await get(app);assert.equal(m.latestAttempt?.id,head.id);assert.equal(m.metrics.confirmedChanges,0);assert.equal(m.zero.oldestSince,since);assert.equal(m.zero.count,1);
  assert.deepEqual(app.state.db.prepare("SELECT verification FROM sync_attempts WHERE run_id=? AND operation='put'").all(obsolete.id),[{verification:'superseded'}]);
  await app.run('normal','cli');assert.equal((await get(app)).metrics.confirmedChanges,1);assert.equal((await get(app)).zero.count,0);
 }finally{await h.cleanup();}
}));

test('manager escapes markup, masks sensitive text and rejects search SQL injection',async()=>temporary(async root=>{
 const app=createApplication(settings(root,{WB_ACCOUNT_ID:scope.account}),{wb:null,logger:silent(),now:()=>new Date(now)});
 try{
  const run={...running('escaped'),scope,metricsVersion:1 as const,status:'failed' as const};app.state.createRun(run);
  app.state.db.prepare('INSERT INTO run_issues VALUES (?,?,?)').run(run.id,0,JSON.stringify({code:'synthetic',barcode:'00001',line:2,message:'<script>alert(1)</script> Bearer opaque-private'}));
  const html=await app.server.inject('/');assert.ok(html.body.includes('&lt;script&gt;'));assert.ok(!html.body.includes('<script>'));assert.ok(!html.body.includes('opaque-private'));
  const status=await app.server.inject('/api/manager');assert.ok(!status.body.includes('opaque-private'));
  assert.equal((await get(app,'/api/manager?barcode='+encodeURIComponent("' OR 1=1 --"))).errors.total,0);
 }finally{await app.close();}
}));
test('scope, source freshness, and last success remain independent of history paging and a rejected new import',async()=>temporary(async root=>{
 const h=await online(root);h.source();const app=h.open();
 try{
  const initial=await app.run('normal','cli');h.advance(1000);
  const wrong:RunReport={...running('different-warehouse'),scope:{account:scope.account,warehouse:2},metricsVersion:1,kind:'sync',status:'completed',complete:true,startedAt:h.now().toISOString(),finishedAt:h.now().toISOString()};app.state.createRun(wrong);
  assert.equal((await get(app)).latestAttempt?.id,initial.id);
  const fail:RunReport={...running('rejected-file'),scope,metricsVersion:1,kind:'sync',status:'failed',startedAt:h.now().toISOString(),finishedAt:h.now().toISOString(),reasons:['source_integrity_mismatch']};app.state.createRun(fail);
  const m=await get(app);assert.equal(m.lastSuccess?.id,initial.id);assert.equal(m.appliedSource?.version,1);assert.equal(m.sourceAgeMs,1000);
  assert.equal((await get(app,'/api/manager?runsPage=2')).latestAttempt?.id,fail.id);
 }finally{await h.cleanup();}
}));

test('partially applied data error counts only rejected IDs and keeps other matches unknown',async()=>temporary(async root=>{
 const h=await online(root);h.simulator.setPages([{cards:[{nmID:1,sizes:[{chrtID:101,skus:['00001']},{chrtID:102,skus:['00003']}]}],cursor:{total:1}}]);h.source('баркод;остаток\n00001;3\n00003;4\n');
 const app=h.open();try{
  h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',status:409,apply:true,applyIds:[102],body:[{code:'IncorrectParameter',data:[{chrtId:101}]}]});
  await app.run('normal','cli');const m=await get(app);
  assert.equal(m.metrics.wbRejectedSizes,1);assert.equal(m.metrics.unknownMatched,1);assert.equal(m.metrics.confirmedChanges,0);
 }finally{await h.cleanup();}
}));
async function online(root:string){
 const h=await wbHarness(root);let app:ReturnType<typeof createApplication>|undefined;
 const config={...h.config,writesEnabled:true,readsEnabled:true,accountId:scope.account,shutdownMs:1000};
 const options={...h.clientOptions,maxReadAttempts:1,semaphore:new RequestSemaphore(2)};
 const reader=new ReadOnlyWbClient(config,h.simulator.token,options);const writer=new WbStockWriter(config,h.simulator.token,options);
 const open=()=>app=createApplication(config,{wb:reader,sender:writer,logger:silent(),now:h.now});
 let version=0;const source=(body='баркод;остаток\n00001;3\n')=>{h.advance(1);const path=csv(root,body);ready(path,{version:++version,generatedAt:h.now().toISOString()});return path;};
 return {...h,open,source,cleanup:async()=>{await app?.close();await h.close();}};
}
const get=async(app:ReturnType<typeof createApplication>,url='/api/manager')=>(await app.server.inject(url)).json<ManagerSnapshot>();

test('first page, API, search and pagination have no CSV or WB capability',async()=>temporary(async root=>{
 let touched=0;const app=createApplication(settings(root,{WB_ACCOUNT_ID:scope.account}),{logger:silent(),source:{read:async()=>{touched++;throw new Error('must_not_read');}},wb:{readCatalog:async()=>{touched++;throw new Error('must_not_call');},readWarehouses:async()=>{touched++;throw new Error('must_not_call');},readStocks:async()=>{touched++;throw new Error('must_not_call');}}});
 try{
  for(const url of ['/','/?barcode=00001','/?positionsPage=2000&runsPage=2','/api/manager','/api/status','/healthz'])assert.equal((await app.server.inject(url)).statusCode,200);
  assert.equal(touched,0);assert.equal((await get(app)).latestAttempt,null);assert.match((await app.server.inject('/')).body,/Первый проход ещё не выполнен/);
  for(const url of ['/?page=-1','/?state=unexpected','/?positionsPage=0','/api/manager?barcode='+('a'.repeat(257))])assert.equal((await app.server.inject(url)).statusCode,400);
 }finally{await app.close();}
}));

for(const [mode,counts] of [['write',[1,0,0]],['baseline',[0,1,0]],['lost',[0,0,1]]] as const){
 test('manager distinguishes '+mode+' result on real simulator without GET consuming quota',async()=>temporary(async root=>{
  const h=await online(root);h.source();if(mode==='baseline')h.simulator.seed(1,101,3);
  if(mode==='lost')h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',apply:true,drop:true});
  const app=h.open();try{
   const run=await app.run('normal','cli');assert.equal(run.status,'completed');const before=h.simulator.requests.length;
   const m=await get(app);assert.deepEqual([m.metrics.confirmedChanges,m.metrics.matched,m.metrics.unknownMatched],counts);
   assert.equal(m.lastSuccess?.id,run.id);assert.equal(m.positions.items[0]?.origins[0]?.barcode,'00001');
   assert.equal((await get(app,'/api/manager?barcode=00001')).positions.total,1);assert.equal((await get(app,'/api/manager?barcode=1')).positions.total,0);
   for(const url of ['/','/?barcode=00001','/?positionsPage=2','/api/status'])assert.equal((await app.server.inject(url)).statusCode,200);
   assert.equal(h.simulator.requests.length,before);
   if(mode==='baseline')assert.match((await app.server.inject('/')).body,/Изменения не потребовались/);
   if(mode==='lost')assert.match((await app.server.inject('/')).body,/доставка части записей неизвестна/);
  }finally{await h.cleanup();}
 }));
}
test('repeated confirmed snapshot is a successful no-change pass, not a new WB observation',async()=>temporary(async root=>{
 const h=await online(root);h.source();const app=h.open();
 try{await app.run('normal','cli');const run=await app.run('normal','cli');const m=await get(app);
  assert.equal(m.latestAttempt?.id,run.id);assert.equal(m.metrics.confirmedChanges+m.metrics.matched+m.metrics.unknownMatched,0);assert.equal(m.queue.confirmed,1);
  assert.match((await app.server.inject('/')).body,/Изменения не потребовались/);
 }finally{await h.cleanup();}
}));
test('source and WB errors retain barcode and physical line; repeated version retains mapping rejection',async()=>temporary(async root=>{
 const h=await online(root);h.source('баркод;остаток\n00001;3\n99999;2\n00003;bad\n');const app=h.open();
 try{
  h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',status:409,body:[{code:'IncorrectParameter',data:[{chrtId:101}]}]});
  await app.run('normal','cli');let m=await get(app);
  assert.equal(m.metrics.rejectedBarcodes,2);assert.equal(m.metrics.wbRejectedSizes,1);
  assert.ok(m.errors.items.some(i=>i.barcode==='00001'&&i.line===2&&i.code==='http_409'));
  const first=m.latestAttempt?.id;await app.run('normal','cli');m=await get(app);
  assert.notEqual(m.latestAttempt?.id,first);assert.equal(m.latestAttempt?.complete,false);assert.equal(m.metrics.rejectedBarcodes,2);
  assert.ok(m.errors.items.some(i=>i.barcode==='99999'&&i.line===3&&i.code==='barcode_not_in_catalog'));
  const found=await get(app,'/api/manager?barcode=99999');assert.equal(found.errors.total,1);assert.equal(found.positions.total,0);
  assert.deepEqual(found.metrics,m.metrics);
 }finally{await h.cleanup();}
}));
test('error lineage is frozen before a new source replaces an in-flight claim',async()=>temporary(async root=>{
 const app=createApplication(settings(root,{WB_ACCOUNT_ID:scope.account}),{wb:null,logger:silent(),now:()=>new Date(now)});
 try{
  const a={...running('claim-a'),scope,metricsVersion:1 as const};app.state.createRun(a);
  const target={warehouseId:1,chrtId:101,amount:3,current:null,origins:[{barcode:'00001',line:2}]};
  app.queue.apply({scope,source:{version:1,generatedAt:new Date(now).toISOString(),importId:a.id,planRunId:a.id},targets:[target],complete:true,now});
  const claim=app.queue.claim(scope,now,now,1,randomUUID,a.id);
  app.queue.apply({scope,source:{version:2,generatedAt:new Date(now+1).toISOString(),importId:a.id,planRunId:a.id},targets:[{...target,origins:[{barcode:'00002',line:20}]}],complete:true,now:now+1});
  app.queue.readFailed(claim,{kind:'temporary',code:'network_error'},now+2,1000);
  assert.ok(app.state.listIssues(a.id,10).some(i=>i.barcode==='00001'&&i.line===2));
  assert.equal(app.manager.read(defaultManagerQuery).positions.items[0]?.origins[0]?.barcode,'00002');
 }finally{await app.close();}
}));
test('oldest pending zero survives heartbeat, retry, failure, stale mode and restart; confirmation or cancellation clears it',async()=>temporary(async root=>{
 let clock=now;let app=createApplication(settings(root,{WB_ACCOUNT_ID:scope.account}),{wb:null,logger:silent(),now:()=>new Date(clock)});
 try{
  const target:Target={warehouseId:1,chrtId:101,amount:0,current:null};
  const input={scope,source:{version:1,generatedAt:new Date(now-3600001).toISOString(),importId:'synthetic'},targets:[target],complete:true,now:now-90000};
  app.queue.apply(input);assert.equal(app.manager.read(defaultManagerQuery).zero.ageMs,90000);
  app.queue.apply({...input,source:{...input.source,version:2},now});app.queue.stale(scope,now,3600000);
  let c=app.queue.claim(scope,now,now,1,randomUUID);app.queue.readFailed(c,{kind:'temporary',code:'network_error'},now,1000);
  assert.equal(app.manager.read(defaultManagerQuery).zero.ageMs,90000);
  await app.close();app=createApplication(settings(root,{WB_ACCOUNT_ID:scope.account}),{wb:null,logger:silent(),now:()=>new Date(clock)});
  app.queue.recover(now);assert.equal(app.manager.read(defaultManagerQuery).zero.ageMs,90000);
  clock+=2000;c=app.queue.claim(scope,clock,clock,1,randomUUID);app.queue.observe(c[0]!,{chrtId:101,amount:0},clock,1000,false);
  assert.equal(app.manager.read(defaultManagerQuery).zero.count,0);
  clock+=1000;app.queue.apply({...input,source:{...input.source,version:3},targets:[{...target,amount:8}],now:clock});
  app.queue.reconcile(scope,app.queue.positions(scope,10),[{chrtId:101,amount:8}],clock);
  clock+=1000;app.queue.apply({...input,source:{...input.source,version:4},now:clock});
  assert.equal(app.manager.read(defaultManagerQuery).zero.oldestSince,clock);
  clock+=1000;app.queue.apply({...input,source:{...input.source,version:5},targets:[{...target,amount:8}],now:clock});assert.equal(app.manager.read(defaultManagerQuery).zero.count,0);
 }finally{await app.close();}
}));
test('100000 positions use SQL pages and indexed exact barcode search without changing overview',async()=>temporary(async root=>{
 const app=createApplication(settings(root,{WB_ACCOUNT_ID:scope.account}),{wb:null,logger:silent(),now:()=>new Date(now)});
 try{
  seedManagerFixture(app.state,app.queue,'large',100000);
  const first=await get(app);assert.equal(first.positions.total,100000);assert.equal(first.positions.items.length,50);assert.equal(first.errors.items.length,50);assert.equal(first.runs.items.length,20);
  const last=await get(app,'/api/manager?positionsPage=2000&errorsPage=2&runsPage=2');assert.equal(last.positions.items[49]?.chrtId,100000);assert.equal(last.errors.items.length,10);assert.equal(last.runs.items.length,5);
  assert.equal(last.latestAttempt?.id,first.latestAttempt?.id);assert.deepEqual(last.metrics,first.metrics);assert.deepEqual(last.zero,first.zero);
  const exact=await get(app,'/api/manager?barcode=1000000099999');assert.equal(exact.positions.total,1);
  assert.equal((await get(app,'/api/manager?barcode=100000009999')).positions.total,0);
  const empty=await app.server.inject('/?barcode=0000000000000');assert.match(empty.body,/Позиции не найдены/);assert.ok(empty.body.includes('Новых подтверждённых записей нет')===false);
  const plan=app.state.db.prepare('EXPLAIN QUERY PLAN SELECT p.id FROM sync_positions p WHERE p.account=? AND p.warehouse=? AND p.id IN (SELECT position_id FROM sync_position_origins WHERE barcode=?) ORDER BY p.id LIMIT 50').all(scope.account,scope.warehouse,'1000000099999');
  assert.match(JSON.stringify(plan),/manager_barcode/);
  const html=await app.server.inject('/');assert.equal((html.body.match(/data-position-row/g)??[]).length,50);assert.equal((html.body.match(/data-error-row/g)??[]).length,50);assert.equal((html.body.match(/data-run-row/g)??[]).length,20);
  assert.ok(Buffer.byteLength(html.body)<200000); // No hidden serialization of the 100000-position catalog.
 }finally{await app.close();}
}));
test('manager renders stale and unavailable WB states and never substitutes preview for ordinary success',async()=>temporary(async root=>{
 const app=createApplication(settings(root,{WB_ACCOUNT_ID:scope.account}),{wb:null,logger:silent(),now:()=>new Date(now)});
 try{
  seedManagerFixture(app.state,app.queue,'stale');assert.match((await app.server.inject('/')).body,/Выгрузка устарела/);
  const before=await get(app);const preview:RunReport={...running('newer-preview'),scope,mode:'dry-run',kind:'sync',status:'preview',complete:true,startedAt:new Date(now).toISOString(),finishedAt:new Date(now).toISOString()};app.state.createRun(preview);
  assert.equal((await get(app)).lastSuccess?.id,before.lastSuccess?.id);assert.equal((await get(app)).latestAttempt?.id,before.latestAttempt?.id);
  app.state.createRun({...preview,id:'newer-reconcile',mode:'normal',kind:'reconcile',status:'completed'});
  assert.equal((await get(app)).lastSuccess?.id,before.lastSuccess?.id);assert.equal((await get(app)).latestAttempt?.id,before.latestAttempt?.id);
  const offline:RunReport={...running('newer-offline'),scope,metricsVersion:1,kind:'sync',status:'failed',startedAt:new Date(now+1).toISOString(),finishedAt:new Date(now+2).toISOString(),reasons:['http_503']};app.state.createRun(offline);
  const html=await app.server.inject('/');assert.match(html.body,/Обновление не состоялось/);assert.match(html.body,/WB недоступен по последней попытке/);
 }finally{await app.close();}
}));
test('migration preserves old history and marks unavailable lineage, metrics and zero age instead of inventing them',async()=>temporary(async root=>{
 const dir=resolve(root,'migrations');mkdirSync(dir);for(const name of ['001_initial.sql','002_source_imports.sql','003_sync_queue.sql'])copyFileSync(resolve(MIGRATIONS,name),resolve(dir,name));
 const path=resolve(root,'state.sqlite3');let state=new SqliteStore(path,dir);state.createRun({...running('old'),status:'completed',complete:true});// Seed the legacy schema directly.
 state.db.prepare('INSERT INTO sync_accounts(account) VALUES (?)').run(scope.account);
 state.db.prepare("INSERT INTO sync_positions(account,warehouse,chrt_id,amount,revision,source_version,source_time,cause,state,queued_at) VALUES (?,1,1,0,1,1,?,'source','ready',?)").run(scope.account,new Date(now).toISOString(),now-90000);state.close();
 state=new SqliteStore(path);const queue=new SqliteSyncQueue(state.db);const reader=new SqliteManagerRead(state,queue,scope,()=>new Date(now),false);const server=createServer(reader,silent());
 try{const m=reader.read(defaultManagerQuery);assert.equal(m.metrics.available,false);assert.equal(m.positions.items[0]?.origins.length,0);assert.equal(m.zero.unknownAge,1);assert.equal(m.zero.ageMs,null);assert.equal((await server.inject('/')).statusCode,200);}finally{await server.close();state.close();}
}));
