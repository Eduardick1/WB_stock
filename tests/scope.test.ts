import { test } from 'node:test';
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { mkdirSync,copyFileSync } from 'node:fs';
import pino from 'pino';
import { createApplication } from '../src/bootstrap.js';
import { SqliteStore } from '../src/infrastructure/sqlite/store.js';
import { SqliteSyncQueue } from '../src/infrastructure/sqlite/sync-queue.js';
import { MIGRATIONS } from '../src/infrastructure/sqlite/migrate.js';
import { ReadOnlyWbClient } from '../src/infrastructure/wb-client.js';
import { WbStockWriter } from '../src/infrastructure/wb-stock-writer.js';
import { csv,ready,temporary,running } from './helpers.js';
import { wbHarness } from './wb-helper.js';
import { defaultManagerQuery } from '../src/domain/manager.js';

test('warehouse publication cannot seed another warehouse with a missing file; versions and manager are scoped',async()=>temporary(async root=>{
  const h=await wbHarness(root);let app:ReturnType<typeof createApplication>|undefined;
  const open=(warehouseId:number,path:string)=>{const config={...h.config,csvPath:path,manifestPath:path+'.ready.json',warehouseId,readsEnabled:true,writesEnabled:true,accountId:'scope-account'};
    return createApplication(config,{wb:new ReadOnlyWbClient(config,h.simulator.token,h.clientOptions),sender:new WbStockWriter(config,h.simulator.token,h.clientOptions),now:h.now,logger:pino({enabled:false})});};
  try{
    const first=csv(root,'баркод;остаток\n00001;8\n');ready(first,{generatedAt:h.now().toISOString()});app=open(1,first);assert.equal((await app.run('normal','cli')).complete,true);await app.close();
    const count=h.simulator.requests.length;const second=resolve(root,'second.csv');app=open(2,second);assert.equal((await app.run('normal','cli')).status,'blocked');
    assert.equal(h.simulator.requests.length,count);assert.equal(h.simulator.amount(2,101),undefined);assert.equal(app.manager.read(defaultManagerQuery).publishedSource,null);
    const {writeFileSync}=await import('node:fs');writeFileSync(second,'баркод;остаток\n00001;3\n');ready(second,{version:1,generatedAt:h.now().toISOString()});assert.equal((await app.run('normal','cli')).complete,true);
    assert.equal(h.simulator.amount(1,101),8);assert.equal(h.simulator.amount(2,101),3);assert.equal(app.manager.read(defaultManagerQuery).publishedSource?.manifest?.version,1);
    assert.equal(app.state.loadPublishedSource(),null);await app.close();app=open(1,first);await app.run('normal','cli');assert.equal(app.manager.read(defaultManagerQuery).positions.items[0]?.amount,8);
  }finally{await app?.close();await h.close();}
}));

test('scope migration retains known warehouse provenance and keeps unscoped publication historical',async()=>temporary(async root=>{
  const dir=resolve(root,'migrations');mkdirSync(dir);for(const name of ['001_initial.sql','002_source_imports.sql','003_sync_queue.sql','004_manager.sql'])copyFileSync(resolve(MIGRATIONS,name),resolve(dir,name));
  const path=resolve(root,'legacy.sqlite3');let store=new SqliteStore(path,dir);store.createRun(running('unknown'));
  store.db.exec("INSERT INTO source_imports(run_id,outcome,source_info) VALUES ('unknown','published','{}'); INSERT INTO source_versions VALUES (1,'unknown','{}'); INSERT INTO active_source VALUES(1,'unknown');");store.close();
  store=new SqliteStore(path,dir);store.createRun({...running('known'),scope:{account:'scope-account',warehouse:1}});
  store.db.exec("INSERT INTO source_imports(run_id,outcome,source_info) VALUES ('known','published','{}'); INSERT INTO source_versions VALUES (2,'known','{}');");store.close();
  store=new SqliteStore(path);try{assert.equal(store.loadPublishedSource({account:'scope-account',warehouse:2}),null);assert.equal(store.loadPublishedSource(),null);assert.deepEqual(store.db.prepare('SELECT count(*) n FROM legacy_source_versions').get(),{n:2});assert.deepEqual(store.db.prepare('SELECT account,warehouse,version FROM source_versions').all(),[{account:'scope-account',warehouse:1,version:2}]);}finally{store.close();}
}));

test('general pending age survives unchanged heartbeat and restart',async()=>temporary(async root=>{
  const h=await wbHarness(root);const config={...h.config,readsEnabled:true,writesEnabled:true,accountId:'age-account'};
  let app:ReturnType<typeof createApplication>;
  const options={...h.clientOptions,maxReadAttempts:1,accountGate:()=>!app||app.queue.summary({account:'age-account',warehouse:1}).cooldownUntil<=h.now().getTime()};
  const open=()=>createApplication(config,{wb:new ReadOnlyWbClient(config,h.simulator.token,options),sender:new WbStockWriter(config,h.simulator.token,options),now:h.now,logger:pino({enabled:false})});
  app=open();try{
    const path=csv(root,'баркод;остаток\n00001;8\n');ready(path,{generatedAt:h.now().toISOString()});h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',status:429,headers:{'Retry-After':'30'}});await app.run('normal','cli');
    const since=app.manager.read(defaultManagerQuery).pending.oldestSince;assert.ok(since!==null);h.advance(1000);ready(path,{version:2,generatedAt:h.now().toISOString()});await app.run('normal','cli');assert.equal(app.manager.read(defaultManagerQuery).pending.oldestSince,since);
    await app.close();app=open();assert.equal(app.manager.read(defaultManagerQuery).pending.oldestSince,since);
  }finally{await app.close();await h.close();}
}));

test('verification batch is atomic when one persisted observation fails',async()=>temporary(async root=>{
  const store=new SqliteStore(resolve(root,'state.sqlite3'));const queue=new SqliteSyncQueue(store.db);const scope={account:'batch-account',warehouse:1};const now=Date.now();
  try{
    queue.apply({scope,source:{version:1,generatedAt:new Date(now).toISOString(),importId:'synthetic'},targets:[1,2].map(chrtId=>({warehouseId:1,chrtId,amount:0,current:null})),complete:true,now});
    let sequence=0;const claims=queue.claim(scope,now,now,1000,()=>String(++sequence));
    store.db.exec("CREATE TRIGGER fail_second_observation BEFORE UPDATE OF observed_amount ON sync_positions WHEN NEW.chrt_id=2 BEGIN SELECT RAISE(ABORT,'synthetic observation failure'); END;");
    assert.throws(()=>queue.observeBatch(claims.map(claim=>({claim,value:{chrtId:claim.chrtId,amount:0},delay:1000})),now,false),/synthetic observation failure/);
    assert.deepEqual(store.db.prepare('SELECT observed_amount,state FROM sync_positions ORDER BY chrt_id').all(),[{observed_amount:null,state:'verify'},{observed_amount:null,state:'verify'}]);
    store.db.exec('DROP TRIGGER fail_second_observation');assert.equal(queue.observeBatch(claims.map(claim=>({claim,value:{chrtId:claim.chrtId,amount:0},delay:1000})),now,false).length,2);
  }finally{store.close();}
}));
