// Synthetic database states for the manager's browser checks. No WB transport or credentials.
import type { RunReport,Target } from '../domain/model.js';
import type { SyncScope } from '../domain/sync.js';
import type { SqliteStore } from '../infrastructure/sqlite/store.js';
import type { SqliteSyncQueue } from '../infrastructure/sqlite/sync-queue.js';
export const managerFixtureScope:SyncScope={account:'manager-layout-test',warehouse:1};
export const managerFixtureTime=Date.UTC(2026,11,10,8);
export type ManagerFixtureState='first'|'partial'|'stale'|'offline'|'large';
export function seedManagerFixture(store:SqliteStore,queue:SqliteSyncQueue,mode:ManagerFixtureState,count=55):void {
  if(mode==='first')return;
  const now=managerFixtureTime;const scope=managerFixtureScope;
  const makeRun=(id:string,started:number,status:RunReport['status']):RunReport=>({id,scope,metricsVersion:1,kind:'sync',mode:'normal',trigger:'timer',status,phase:'finished',complete:status==='completed',startedAt:new Date(started).toISOString(),finishedAt:new Date(started+1000).toISOString(),sourceHash:null,reasons:[],counts:{rows:count,barcodes:count,mappedSizes:count,plannedPairs:count,issues:0,accepted:0,confirmed:0}});
  for(let i=0;i<24;i++)store.createRun(makeRun('synthetic-history-'+i,now-3600000-i*1000,'completed'));
  const run=makeRun('synthetic-'+mode,now-5000,mode==='offline'?'failed':'partial');run.diagnosticsRunId=run.id;
  if(mode==='offline')run.reasons=['network_error'];
  if(mode==='stale')run.reasons=['source_expired'];
  if(mode==='partial'||mode==='large')run.reasons=['input_quarantine'];
  store.createRun(run);
  const targets:Target[]=Array.from({length:count},(_,i)=>({warehouseId:1,chrtId:i+1,amount:i%7,current:null,origins:[{barcode:String(1000000000000+i),line:i+2}]}));
  queue.apply({scope,source:{version:1,generatedAt:new Date(now-(mode==='stale'?7200000:600000)).toISOString(),importId:run.id,planRunId:run.id},targets,complete:true,now:now-900000});
  store.db.prepare("UPDATE sync_positions SET state='confirmed',observed_amount=amount,confirmed_amount=amount").run();
  // A known pending zero plus an error containing deliberate long layout data.
  store.db.prepare("UPDATE sync_positions SET state='data_error',error=? WHERE chrt_id=1").run('synthetic_long_error_'+'long_value_'.repeat(28));
  store.db.prepare("UPDATE sync_positions SET state='ready' WHERE chrt_id=2").run();
  for(let i=0;i<60;i++)store.db.prepare('INSERT INTO run_issues VALUES (?,?,?)').run(run.id,i,JSON.stringify({code:i?'quantity_empty':'synthetic_layout_stress',message:i?'Количество не указано.':'Синтетическая длинная причина '+'длинное_значение_'.repeat(35),barcode:String(1000000000000+i),line:i+2}));
  if(mode==='stale')queue.stale(scope,now,3600000);
}
