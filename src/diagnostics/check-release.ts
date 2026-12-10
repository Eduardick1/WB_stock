// Release probe. Shared CLI/bootstrap; only synthetic credentials and loopback transport.
import assert from 'node:assert/strict';
import { fork, spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, writeFileSync, readFileSync, existsSync, copyFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { setTimeout as delay } from 'node:timers/promises';
import { main } from '../main.js';
import { createApplication } from '../bootstrap.js';
import { API_URLS, ROOT } from '../infrastructure/config.js';
import { createWbSimulator, SIMULATOR_TOKEN } from './wb-simulator.js';

const self=fileURLToPath(import.meta.url);
const args=parseArgs({options:{out:{type:'string'},worker:{type:'string'},readme:{type:'boolean'}}}).values;
interface Input { origin:string; env:string; preview:boolean; out:string }
async function worker(input:Input){
  assert.match(input.origin,/^http:\/\/127\.0\.0\.1:\d+$/);
  let app:ReturnType<typeof createApplication>;
  await main({args:['sync','--once',...(input.preview?['--dry-run']:[]),'--env-file',input.env],environ:{},
    createApp:settings=>{app=createApplication(settings,{token:SIMULATOR_TOKEN,transport:async(url,init)=>{
      assert.equal(typeof url,'string');const parsed=new URL(String(url));assert.ok(Object.values(API_URLS).includes(parsed.origin));assert.equal(parsed.search,'');assert.equal(parsed.hash,'');
      return fetch(input.origin+parsed.pathname,init);
    }});return app;},onReady:async application=>{
      const address=await application.listen(false);const close=application.close;
      application.close=async()=>{try{const manager=await(await fetch(address+'/api/manager')).json();const html=await(await fetch(address+'/')).text();writeFileSync(resolve(input.out,'manager.json'),JSON.stringify(manager));writeFileSync(resolve(input.out,'manager.html'),html);process.send?.({type:'snapshot',manager,queueRows:application.state.db.prepare('SELECT amount desired,observed_amount observed,state FROM sync_positions ORDER BY chrt_id').all(),published:application.state.loadPublishedSource({account:'release-synthetic',warehouse:1})});}finally{await close();}};
    }});
  process.disconnect?.();
}
function cleanEnv(){return Object.fromEntries(Object.entries(process.env).filter(([key])=>!/^(WB_|STOCKS_|STATE_DB_|HTTP_|SYNC_|CATALOG_|SHUTDOWN_)/.test(key)));}
async function npmCommand(command:string[],envFile:string|undefined,log:string){
  const npm=process.env['npm_execpath'];assert.ok(npm,'run_using_npm_script');
  const child=spawn(process.execPath,[npm,...command,...(envFile?[...(command.includes('--')?[]:['--']),'--env-file',envFile]:[])],{cwd:ROOT,env:cleanEnv(),windowsHide:true});
  let output='';child.stdout.on('data',chunk=>{output+=String(chunk);});child.stderr.on('data',chunk=>{output+=String(chunk);});
  const [code]=await once(child,'exit',{signal:AbortSignal.timeout(90000)});writeFileSync(log,output);return code;
}
async function probe(){
  const out=resolve(args.out??resolve(ROOT,'.local/release-check'));assert.ok(!existsSync(out),'output_must_be_new');mkdirSync(out,{recursive:true});
  const offline=resolve(out,'offline.env');writeFileSync(offline,`STOCKS_CSV_PATH=${resolve(out,'missing.csv')}\nSTATE_DB_PATH=${resolve(out,'offline.sqlite3')}\nWB_READS_ENABLED=false\nWB_WRITES_ENABLED=false\nWB_ACCOUNT_ID=release-synthetic\nHTTP_PORT=0\n`);
  if(args.readme){assert.ok(!existsSync(resolve(ROOT,'.env')),'readme_probe_requires_no_env');copyFileSync(resolve(ROOT,'.env.example'),resolve(ROOT,'.env'));}
  const selectedEnv=args.readme?undefined:offline;
  const npm=process.env['npm_execpath'];assert.ok(npm,'run_using_npm_script');
  const server=spawn(process.execPath,[npm,'start',...(selectedEnv?['--','--env-file',selectedEnv]:[])],{cwd:ROOT,env:cleanEnv(),windowsHide:true});
  let stdout='';let stderr='';server.stdout.on('data',chunk=>{stdout+=String(chunk);});server.stderr.on('data',chunk=>{stderr+=String(chunk);});const exited=once(server,'exit');
  let address='';try{for(let i=0;i<600;i++){for(const line of stdout.split(/\r?\n/)){try{const value=JSON.parse(line) as {event?:string;address?:string};if(value.event==='listening'&&value.address)address=value.address;}catch{}}
      if(address)break;if(server.exitCode!==null)throw Error('npm_start_exited');await delay(100);}
    assert.ok(address,'npm_start_listening');assert.equal((await fetch(address+'/healthz')).status,200);assert.equal((await fetch(address+'/')).status,200);assert.equal((await fetch(address+'/api/status')).status,200);
  }finally{if(server.exitCode===null){if(process.platform==='win32')spawnSync('taskkill',['/PID',String(server.pid),'/T','/F'],{windowsHide:true,stdio:'ignore'});else server.kill('SIGTERM');}await exited;writeFileSync(resolve(out,'npm-start.stdout'),stdout);writeFileSync(resolve(out,'npm-start.stderr'),stderr);}
  assert.equal(await npmCommand(['run','sync'],selectedEnv,resolve(out,'npm-sync-missing.stdout')),1); // --once is mandatory
  assert.equal(await npmCommand(['run','sync','--','--once'],selectedEnv,resolve(out,'npm-sync-once.stdout')),2);
  assert.equal(await npmCommand(['run','sync','--','--once','--dry-run'],selectedEnv,resolve(out,'npm-preview.stdout')),2);
  const local=resolve(out,'simulator');mkdirSync(local);const csv=Buffer.from('баркод;остаток\n00001;8\n00002;0\n00003;3\n');const csvPath=resolve(local,'stocks.csv');writeFileSync(csvPath,csv);writeFileSync(csvPath+'.ready.json',JSON.stringify({schemaVersion:1,kind:'full',version:1,generatedAt:new Date().toISOString(),sha256:createHash('sha256').update(csv).digest('hex'),bytes:csv.length,rows:3}));
  const env=resolve(local,'worker.env');writeFileSync(env,`STOCKS_CSV_PATH=${csvPath}\nSTATE_DB_PATH=${resolve(local,'state.sqlite3')}\nWB_READS_ENABLED=true\nWB_WRITES_ENABLED=true\nWB_WAREHOUSE_ID=1\nWB_ACCOUNT_ID=release-synthetic\nHTTP_PORT=0\n`);
  const sim=createWbSimulator({pages:[{cards:[{nmID:11,sizes:[{chrtID:101,skus:['00001']},{chrtID:102,skus:['00002']},{chrtID:103,skus:['00003']}]}],cursor:{total:1}}]});for(const id of [101,102,103])sim.seed(1,id,1);
  const origin=await sim.start();const stages:unknown[]=[];
  async function run(preview:boolean,name:string){const path=resolve(local,name);mkdirSync(path);const input={origin,env,preview,out:path};const config=resolve(path,'input.json');writeFileSync(config,JSON.stringify(input));const child=fork(self,['--worker',config],{cwd:ROOT,env:cleanEnv(),silent:true,windowsHide:true});let output='';let errors='';let snapshot:unknown;
    child.stdout?.on('data',chunk=>{output+=String(chunk);});child.stderr?.on('data',chunk=>{errors+=String(chunk);});child.on('message',message=>{snapshot=message;});
    let code:unknown;try{[code]=await once(child,'exit',{signal:AbortSignal.timeout(45000)});}finally{if(child.exitCode===null)child.kill();writeFileSync(resolve(path,'stdout'),output);writeFileSync(resolve(path,'stderr'),errors);}assert.equal(code,0);assert.ok(snapshot);assert.equal(errors,'');stages.push({name,code,snapshot});return snapshot as {queueRows:{desired:number;observed:number;state:string}[];published:unknown;manager:{positions:{items:{amount:number;observedAmount:number;state:string}[]};metrics:{confirmedChanges:number}}};}
  try{const preview=await run(true,'preview');assert.deepEqual(preview.queueRows,[]);assert.equal(preview.published,null);assert.equal(sim.requests.filter(r=>r.method==='PUT').length,0);
    const normal=await run(false,'once');assert.deepEqual(normal.queueRows.map(r=>[r.desired,r.observed,r.state]),[[8,8,'confirmed'],[0,0,'confirmed'],[3,3,'confirmed']]);assert.deepEqual([101,102,103].map(id=>sim.amount(1,id)),[8,0,3]);assert.equal(normal.manager.metrics.confirmedChanges,3);assert.deepEqual(normal.manager.positions.items.map(r=>[r.amount,r.observedAmount,r.state]).sort((a,b)=>Number(a[0])-Number(b[0])),[[0,0,'confirmed'],[3,3,'confirmed'],[8,8,'confirmed']]);
    const puts=sim.requests.filter(r=>r.method==='PUT').length;await run(false,'repeat');assert.equal(sim.requests.filter(r=>r.method==='PUT').length,puts);assert.equal(puts,1);
    const report={status:'ok',evidence:'local_http_simulator_only',start:{command:selectedEnv?'npm start -- --env-file <offline.env>':'npm start',http:[200,200,200],shutdown:process.platform==='win32'?'forced_process_tree_shutdown_then_ownership_reacquired':'SIGTERM'},offline:{missingOnce:2,missingPreview:2,missingOnceFlag:1},simulator:{stages,requests:sim.requests,final:[8,0,3],putCount:puts},realWb:'not_run'};
    writeFileSync(resolve(out,'result.json'),JSON.stringify(report,null,2));console.log(JSON.stringify({status:'ok',out,putCount:puts,confirmed:3,realWb:'not_run'}));
  }finally{await sim.close();}
}
try{if(args.worker)await worker(JSON.parse(readFileSync(args.worker,'utf8')) as Input);else await probe();}catch{console.error(JSON.stringify({status:'failed',code:'release_probe_failed'}));process.exitCode=1;process.disconnect?.();}
