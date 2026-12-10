// Diagnostic process: shared CLI/bootstrap and all production IO implementations.
import { readFileSync,writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import pino from 'pino';
import { main } from '../main.js';
import { createApplication } from '../bootstrap.js';
import { API_URLS } from '../infrastructure/config.js';
import { realClock } from '../infrastructure/runtime.js';
import { SIMULATOR_TOKEN } from './wb-simulator.js';
import { LoadClock,realStamp } from './load-clock.js';
import { seededRandom } from './load-data.js';
import type { SyncEvent } from '../application/sync-once.js';
import type { RunReport } from '../domain/model.js';

export interface WorkerInput {root:string;origin:string;clock:'real'|'virtual';entry:'cli'|'timer';epoch:number;size:number;seed:number;version:number;armTimer:boolean;concurrency?:number;intervalSeconds?:number;pauseAfterBatch?:boolean;}
const input=JSON.parse(readFileSync(process.argv[2]!,'utf8')) as WorkerInput;
if(!/^http:\/\/127\.0\.0\.1:\d+$/.test(input.origin))throw new Error('loopback_required');
const virtual=input.clock==='virtual'?new LoadClock(input.epoch):undefined;
const clock=virtual??realClock;const trace:Record<string,unknown>[]=[];const runs=new Set<string>();
let app:ReturnType<typeof createApplication>;let address='';let capturing=false;let finishing=false;let armed=!input.armTimer;let requestId=0;let barrier=false;
let queuePeak=0;let queueRealPeak=0;let pendingRealStart:number|null=null;
let manager:unknown;let status:unknown;let pageBytes=0;let pageMs=0;let pageRows=0;let uiWbRequests=0;
const send=(value:unknown)=>process.send?.(value);
function sample(){
  if(!app)return;
  const row=app.state.db.prepare("SELECT min(pending_since) oldest FROM sync_positions WHERE state<>'confirmed'").get() as {oldest:number|null};
  if(row.oldest!==null){queuePeak=Math.max(queuePeak,clock.now().getTime()-row.oldest);pendingRealStart??=realStamp();queueRealPeak=Math.max(queueRealPeak,realStamp()-pendingRealStart);}else pendingRealStart=null;
}
function onEvent(event:SyncEvent){
  if(!runs.has(event.run.id)){runs.add(event.run.id);if(virtual)virtual.active++;}
  if(virtual&&event.type==='read_start')virtual.io++;
  if(virtual&&event.type==='read_end')virtual.io--;
  sample();trace.push({type:event.type,runId:event.run.id,realAt:realStamp(),logicalAt:clock.now().getTime(),sourceVersion:event.run.source?.manifest?.version,phase:event.run.phase,status:event.run.status});
  if(event.type==='batch_verified'&&input.pauseAfterBatch&&!barrier){barrier=true;send({type:'barrier',logicalAt:clock.now().getTime()});}
  if(event.type==='finished'){
    runs.delete(event.run.id);if(virtual)virtual.active--;
    send({type:'run',report:event.run,logicalAt:clock.now().getTime()});
    if(input.entry==='timer'&&!armed&&event.run.complete){if(virtual)virtual.externalWait=true;send({type:'readyForFile',logicalAt:clock.now().getTime()});}
    if(input.entry==='timer'&&armed&&!finishing&&event.run.complete&&app.queue.applied({account:'load-account',warehouse:1})?.version===input.version){
      finishing=true;app.stopScheduling();setImmediate(()=>{void finishTimer(event.run).catch(fail);});
    }
  }
}
async function capture(){
  if(capturing||!address)return;capturing=true;sample();
  const before=requestId;
  manager=await(await fetch(address+'/api/manager')).json();status=await(await fetch(address+'/api/status')).json();
  const start=realStamp();const html=await(await fetch(address+'/')).text();pageMs=realStamp()-start;pageBytes=Buffer.byteLength(html);pageRows=(html.match(/data-position-row/g)??[]).length;
  writeFileSync(resolve(input.root,'manager.html'),html);writeFileSync(resolve(input.root,'manager.json'),JSON.stringify(manager));writeFileSync(resolve(input.root,'status.json'),JSON.stringify(status));
  uiWbRequests=requestId-before;
}
function done(report?:RunReport){
  virtual?.stop();send({type:'done',code:process.exitCode??0,report,trace,queuePeakMs:queuePeak,queueRealPeakMs:queueRealPeak,peakRssKiB:process.resourceUsage().maxRSS,pageBytes,pageMs,pageRows,uiWbRequests,logicalAt:clock.now().getTime(),realAt:realStamp(),waits:virtual?.waits.length??null});process.disconnect?.();
}
async function finishTimer(report:RunReport){await app.whenIdle();if(virtual)virtual.externalWait=true;await capture();await app.close();process.exitCode=0;done(report);}
function fail(error:unknown){virtual?.stop();send({type:'error',message:error instanceof Error?error.message:'worker_error'});process.exitCode=1;void (app?app.close():Promise.resolve()).finally(()=>process.disconnect?.());}
const environ:NodeJS.ProcessEnv={STOCKS_CSV_PATH:resolve(input.root,'stocks.csv'),STATE_DB_PATH:resolve(input.root,'state.sqlite3'),STOCKS_MANIFEST_PATH:resolve(input.root,'stocks.csv.ready.json'),WB_ACCOUNT_ID:'load-account',WB_WAREHOUSE_ID:'1',WB_READS_ENABLED:'true',WB_WRITES_ENABLED:'true',HTTP_HOST:'127.0.0.1',HTTP_PORT:'0',WB_REQUESTS_PER_MINUTE:'60',WB_BURST:'1',WB_CONCURRENCY:String(input.concurrency??4),WB_BATCH_SIZE:'1000',SYNC_INTERVAL_SECONDS:String(input.intervalSeconds??60),CATALOG_REFRESH_SECONDS:'600',WB_REQUEST_TIMEOUT_MS:'20000',SHUTDOWN_TIMEOUT_MS:'1000'};
writeFileSync(resolve(input.root,'worker.env'),Object.entries(environ).map(([k,v])=>k+'='+v).join('\n'));
process.on('message',message=>{
  if(typeof message==='object'&&message!==null&&'type' in message){
    if(message.type==='published'){armed=true;if(virtual)virtual.externalWait=false;}
    if(message.type==='shutdown'){void app.close().then(()=>{virtual?.stop();process.disconnect?.();});}
  }
});
send({type:'boot'});
void virtual?.pump().catch(fail);
await main({args:[input.entry==='cli'?'sync':'serve',...(input.entry==='cli'?['--once']:[]),'--env-file',resolve(input.root,'worker.env')],environ,
  createApp:settings=>{
    app=createApplication(settings,{clock,token:SIMULATOR_TOKEN,random:seededRandom(input.seed),logger:pino({enabled:false}),onEvent,
      transport:async(url,init)=>{
        if(barrier&&init?.method==='PUT')await new Promise<void>(()=>undefined);
        if(typeof url!=='string')throw new Error('load_transport_url');const parsed=new URL(url);
        if(!Object.values(API_URLS).includes(parsed.origin)||parsed.search||parsed.hash)throw new Error('load_outbound_refused');
        let purpose=parsed.pathname.includes('/cards/')?'catalog':parsed.pathname.endsWith('/warehouses')?'warehouses':'put';
        if(init?.method==='POST'&&parsed.pathname.includes('/stocks/')){
          const payload=JSON.parse(String(init.body)) as {chrtIds:number[]};
          const row=app.state.db.prepare('SELECT writes FROM sync_positions WHERE account=? AND warehouse=1 AND chrt_id=?').get('load-account',payload.chrtIds[0]) as {writes:number}|undefined;
          purpose=row?.writes?'verification':'initial';
        }
        sample();if(virtual)virtual.io++;
        try{return await fetch(input.origin+parsed.pathname,{...init,headers:{...init?.headers,'x-simulator-purpose':purpose,'x-simulator-request-id':String(++requestId),'x-simulator-time':String(clock.now().getTime())}});}
        finally{if(virtual)virtual.io--;sample();}
      }});
    const close=app.close;app.close=async()=>{if(input.entry==='cli')await capture();await close();};return app;
  },onReady:async application=>{if(input.entry==='cli')address=await application.listen(false);else {const listen=application.listen;application.listen=async withTimer=>{address=await listen(withTimer);send({type:'listening',address});return address;};}
  }
}).then(()=>{if(input.entry==='cli')done();}).catch(fail);
