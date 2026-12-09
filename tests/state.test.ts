import { test } from 'node:test';
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { mkdirSync, copyFileSync, writeFileSync } from 'node:fs';
import Database from 'better-sqlite3';
import pino from 'pino';
import { SqliteStore } from '../src/infrastructure/sqlite/store.js';
import { MIGRATIONS } from '../src/infrastructure/sqlite/migrate.js';
import { acquireOwnership } from '../src/infrastructure/sqlite/ownership.js';
import { CsvSource } from '../src/infrastructure/csv-source.js';
import { createApplication } from '../src/bootstrap.js';
import { runExitCode } from '../src/application/sync-once.js';
import { temporary, csv, catalog, settings, running } from './helpers.js';
import { wbHarness } from './wb-helper.js';
import { catalogPages } from '../src/diagnostics/wb-simulator.js';

const silent = () => pino({enabled:false});
test('new database migrates; reopening keeps history and does not repeat migration',async()=>temporary(async root=>{
  const path=resolve(root,'state.sqlite3');let store=new SqliteStore(path);store.createRun(running());store.close();
  store=new SqliteStore(path);try{assert.equal(store.listRuns(10).length,1);assert.deepEqual(store.db.prepare('SELECT count(*) AS count FROM schema_migrations').get(),{count:2});}finally{store.close();}
}));
test('failed migration rolls back its DDL and leaves existing data intact',async()=>temporary(async root=>{
  const migrations=resolve(root,'migrations');mkdirSync(migrations);copyFileSync(resolve(MIGRATIONS,'001_initial.sql'),resolve(migrations,'001_initial.sql'));
  const path=resolve(root,'state.sqlite3');const store=new SqliteStore(path,migrations);store.createRun(running());store.close();
  writeFileSync(resolve(migrations,'002_failure.sql'),'CREATE TABLE half_done(value TEXT); INVALID SQL;');
  assert.throws(()=>new SqliteStore(path,migrations),/migration_failed/);const db=new Database(path);
  try{assert.equal(db.prepare("SELECT name FROM sqlite_master WHERE name='half_done'").get(),undefined);assert.deepEqual(db.prepare('SELECT count(*) AS count FROM sync_runs').get(),{count:1});}finally{db.close();}
}));
test('modified applied migration and unknown future schema fail safely',async()=>temporary(async root=>{
  const migrations=resolve(root,'migrations');mkdirSync(migrations);const file=resolve(migrations,'001_initial.sql');copyFileSync(resolve(MIGRATIONS,'001_initial.sql'),file);
  const path=resolve(root,'state.sqlite3');new SqliteStore(path,migrations).close();writeFileSync(file,'-- changed\n');assert.throws(()=>new SqliteStore(path,migrations),/migration_checksum_mismatch/);
  const db=new Database(path);db.prepare('INSERT INTO schema_migrations VALUES (999,?,?,?)').run('future','sum','time');db.close();
  copyFileSync(resolve(MIGRATIONS,'001_initial.sql'),file);assert.throws(()=>new SqliteStore(path,migrations),/unknown_database_version/);
}));
test('one process owns a database and ownership can be reacquired after close',async()=>temporary(async root=>{
  const path=resolve(root,'state.sqlite3');const release=acquireOwnership(path);assert.throws(()=>acquireOwnership(path),/state_in_use_or_unavailable/);release();release();acquireOwnership(path)();
}));
test('dry-run plans are persisted without accepted or confirmed WB writes',async()=>temporary(async root=>{
  csv(root);const app=createApplication(settings(root),{logger:silent()});
  try{await app.state.saveCatalog(catalog,new AbortController().signal);const result=await app.run('dry-run','cli');assert.equal(result.status,'preview');assert.equal(runExitCode(result),0);assert.equal(result.counts.plannedPairs,1);assert.equal(result.counts.accepted,0);assert.equal(result.counts.confirmed,0);
    assert.deepEqual(app.state.db.prepare('SELECT amount,current_amount FROM plan_targets').get(),{amount:3,current_amount:null});
  }finally{await app.close();}
}));
test('normal pass remains blocked even with a complete plan',async()=>temporary(async root=>{
  csv(root);const app=createApplication(settings(root),{logger:silent()});try{await app.state.saveCatalog(catalog,new AbortController().signal);const run=await app.run('normal','cli');assert.equal(run.status,'blocked');assert.equal(runExitCode(run),2);assert.ok(run.reasons.includes('wb_writes_blocked_O1_O6'));}finally{await app.close();}
}));
test('same input reuses its content but preserves distinct pass history',async()=>temporary(async root=>{
  csv(root);const app=createApplication(settings(root),{logger:silent()});try{await app.run('dry-run','cli');await app.run('dry-run','timer');assert.equal(app.state.listRuns(10).length,2);assert.deepEqual(app.state.db.prepare('SELECT count(*) AS count FROM snapshots').get(),{count:1});}finally{await app.close();}
}));
test('recovery explicitly interrupts unfinished work',async()=>temporary(async root=>{
  csv(root);const path=resolve(root,'state.sqlite3');const store=new SqliteStore(path);store.createRun(running());store.close();
  const app=createApplication(settings(root),{logger:silent()});try{const run=app.state.listRuns(10)[0];assert.equal(run?.status,'interrupted');assert.ok(run?.reasons.includes('previous_process_terminated'));}finally{await app.close();}
}));
test('cancelled catalog publication keeps the previous catalog',async()=>temporary(async root=>{
  const store=new SqliteStore(resolve(root,'state.sqlite3'));try{await store.saveCatalog(catalog,new AbortController().signal);const abort=new AbortController();abort.abort();await assert.rejects(store.saveCatalog({...catalog,sizes:[]},abort.signal),/interrupted/);assert.deepEqual(store.loadCatalog(),catalog);}finally{store.close();}
}));
test('missing source is blocked, invalid source is failed, both have finished status',async()=>temporary(async root=>{
  const app=createApplication(settings(root),{logger:silent()});try{const missing=await app.run('normal','cli');assert.equal(missing.status,'blocked');assert.ok(missing.finishedAt);csv(root,'wrong header');const invalid=await app.run('dry-run','cli');assert.equal(invalid.status,'failed');assert.equal(runExitCode(invalid),1);}finally{await app.close();}
}));
test('CLI and timer use the same calculation',async()=>temporary(async root=>{
  csv(root);const app=createApplication(settings(root),{logger:silent()});try{await app.state.saveCatalog(catalog,new AbortController().signal);const first=await app.run('dry-run','cli');const second=await app.run('dry-run','timer');assert.deepEqual(first.counts,second.counts);assert.deepEqual(first.reasons,second.reasons);}finally{await app.close();}
}));
test('a fresh persisted catalog avoids reloading all pages on every pass',async()=>temporary(async root=>{
  csv(root);const h=await wbHarness(root,{pages:catalogPages(catalog)});
  const app=createApplication(settings(root),{logger:silent(),wb:h.reader,now:h.now});
  try{await app.run('dry-run','cli');await app.run('dry-run','timer');assert.equal(h.simulator.requests.filter(r=>r.path==='/content/v2/get/cards/list').length,1);}finally{await app.close();await h.close();}
}));
test('100000 planned pairs persist in bounded batches',async()=>temporary(async root=>{
  const store=new SqliteStore(resolve(root,'state.sqlite3'));try{store.createRun(running());const targets=Array.from({length:100000},(_,i)=>({warehouseId:1,chrtId:i+1,amount:i%2,current:null}));await store.savePlan('test-run',targets,[],new AbortController().signal);assert.deepEqual(store.db.prepare('SELECT count(*) AS count FROM plan_targets').get(),{count:100000});}finally{store.close();}
}));
