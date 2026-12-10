import { test } from 'node:test';
import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { resolve } from 'node:path';
import { writeFileSync, existsSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import { ROOT } from '../src/infrastructure/config.js';
import { SqliteStore } from '../src/infrastructure/sqlite/store.js';
import { SqliteSyncQueue } from '../src/infrastructure/sqlite/sync-queue.js';
import { isRecord } from '../src/domain/model.js';
import { temporary, csv, cli, catalog } from './helpers.js';

async function start(root:string,slow=false){
  const child=fork(resolve(ROOT,'dist/tests/server-child.js'),[],{cwd:ROOT,silent:true,windowsHide:true,env:{...process.env,STOCKS_CSV_PATH:resolve(root,'input.csv'),STOCKS_MANIFEST_PATH:resolve(root,'input.csv.ready.json'),STATE_DB_PATH:resolve(root,'state.sqlite3'),WB_ACCOUNT_ID:'test-account',WB_WAREHOUSE_ID:'1',WB_READS_ENABLED:'false',WB_WRITES_ENABLED:'false',HTTP_HOST:'127.0.0.1',HTTP_PORT:'0',SHUTDOWN_TIMEOUT_MS:'10',SYNC_INTERVAL_SECONDS:'60',TEST_SLOW_SOURCE:String(slow)}});
  child.stdout?.resume();child.stderr?.resume();
  const timeout=AbortSignal.timeout(10000);const [message]=await once(child,'message',{signal:timeout});
  if(!isRecord(message)||message['type']!=='ready'||typeof message['address']!=='string'){child.kill();throw new Error('test_child_not_ready');}
  const exited=once(child,'exit');
  return {child,address:message['address'],exited,stop:async()=>{child.send({type:'shutdown'});const [code]=await exited;assert.equal(code,0);}};
}
async function waitForRun(address:string,status?:string){
  for(let attempt=0;attempt<100;attempt++){
    const report:unknown=await (await fetch(address+'/api/status')).json();
    if(isRecord(report)&&Array.isArray(report['runs'])&&isRecord(report['runs'][0])){const run=report['runs'][0];if(!status||run['status']===status)return run;}
    await delay(20);
  }throw new Error('run_did_not_reach_expected_state');
}
test('clean server start, health, HTML and restart with the same database',async()=>temporary(async root=>{
  csv(root);const first=await start(root);
  try{assert.equal((await fetch(first.address+'/healthz')).status,200);await waitForRun(first.address,'blocked');const html=await(await fetch(first.address)).text();assert.ok(html.includes('Синхронизация остатков'));assert.ok(html.includes('Запись WB отключена'));assert.equal((await fetch(first.address+'/?page=-1')).status,400);
    const busy=await cli(root,['sync','--once']);assert.equal(busy.code,1);assert.ok(busy.output.includes('state_in_use_or_unavailable'));
  }finally{await first.stop();}
  const second=await start(root);try{await waitForRun(second.address,'blocked');}finally{await second.stop();}
  const state=new SqliteStore(resolve(root,'state.sqlite3'));try{assert.ok(state.listRuns(10).length>=2);}finally{state.close();}
}));
test('both one-shot modes exit explicitly and release database ownership',async()=>temporary(async root=>{
  csv(root);const state=new SqliteStore(resolve(root,'state.sqlite3'));new SqliteSyncQueue(state.db).bindAccount('test-account');await state.saveCatalog(catalog,new AbortController().signal);state.close();
  const preview=await cli(root,['sync','--once','--dry-run']);assert.equal(preview.code,0);assert.ok(preview.output.includes('"status":"preview"'));
  const normal=await cli(root,['sync','--once']);assert.equal(normal.code,2);assert.ok(normal.output.includes('"status":"blocked"'));assert.equal(preview.stderr,'');assert.equal(normal.stderr,'');
}));
test('bad configuration and incorrect dry-run flags do not create a database or leak values',async()=>temporary(async root=>{
  csv(root);const result=await cli(root,['sync','--once'],{SYNC_INTERVAL_SECONDS:'PRIVATE_CANARY'});assert.equal(result.code,1);assert.ok(!result.output.includes('PRIVATE_CANARY'));assert.equal(existsSync(resolve(root,'state.sqlite3')),false);
  const flags=await cli(root,['sync','--dry-run']);assert.equal(flags.code,1);assert.ok(flags.output.includes('flags_require_sync_once'));
}));
test('controlled process shutdown interrupts active work and releases all resources',async()=>temporary(async root=>{
  csv(root);const service=await start(root,true);await waitForRun(service.address,'running');await service.stop();
  const state=new SqliteStore(resolve(root,'state.sqlite3'));try{assert.equal(state.listRuns(1)[0]?.status,'interrupted');}finally{state.close();}
  const next=await cli(root,['sync','--once']);assert.equal(next.code,2);
}));
test('hard process termination is recovered as interrupted on the next startup',async()=>temporary(async root=>{
  csv(root);const service=await start(root,true);await waitForRun(service.address,'running');service.child.kill('SIGKILL');await service.exited;
  const result=await cli(root,['sync','--once']);assert.equal(result.code,2);
  const state=new SqliteStore(resolve(root,'state.sqlite3'));try{assert.ok(state.listRuns(10).some(run=>run.status==='interrupted'&&run.reasons.includes('previous_process_terminated')));}finally{state.close();}
}));
test('env file is accepted by the actual CLI',async()=>temporary(async root=>{
  csv(root);const path=resolve(root,'config.env');writeFileSync(path,'WB_READS_ENABLED=false\nSYNC_INTERVAL_SECONDS=60\n');const result=await cli(root,['sync','--once','--dry-run','--env-file',path]);assert.equal(result.code,2);assert.ok(result.output.includes('catalog_unavailable'));
}));
