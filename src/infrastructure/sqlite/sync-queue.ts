import type Database from 'better-sqlite3';
import type { ApplyTargets, PositionState, QueueClaim, QueuePosition, QueueSummary, SourceEpoch, SyncQueue, SyncScope } from '../../domain/sync.js';
import type { Observation, WbFailure,Origin } from '../../domain/model.js';
import { AppError } from '../../domain/model.js';

interface Row {
  id:number; account:string; warehouse:number; chrt_id:number; amount:number; revision:number; source_version:number; source_time:string;
  cause:'source'|'stale_zero'; state:PositionState; confirmed_amount:number|null; observed_amount:number|null; last_attempt:string|null;
  active_attempt:string|null; risk:number; writes:number; probes:number; hold_at:number|null; error:string|null; next_at:number;
  origin_json:string|null;origin_version:number|null;
}
export class SqliteSyncQueue implements SyncQueue {
  constructor(private readonly db:Database.Database) {}
  bindAccount(account:string):void {
    this.db.transaction(()=>{
      const identity=this.db.prepare<[],{account:string}>('SELECT account FROM sync_identity WHERE singleton=1').get();
      if(identity&&identity.account!==account)throw new AppError('database_account_mismatch');
      if(!identity){this.db.prepare('INSERT INTO sync_identity VALUES (1,?)').run(account);this.db.prepare('UPDATE catalog_generations SET active=0 WHERE active=1').run();}
    }).immediate();
  }
  applied(s:SyncScope):SourceEpoch|null {
    const row=this.db.prepare<[string,number],{source_version:number;source_time:string;import_id:string;plan_run_id:string|null}>('SELECT source_version,source_time,import_id,plan_run_id FROM sync_scopes WHERE account=? AND warehouse=?').get(s.account,s.warehouse);
    return row?{version:row.source_version,generatedAt:row.source_time,importId:row.import_id,...(row.plan_run_id?{planRunId:row.plan_run_id}:{})}:null;
  }
  apply(input:ApplyTargets):number {
    const {scope:s,source,now}=input;let changed=0;
    this.db.transaction(()=>{
      this.db.prepare('INSERT OR IGNORE INTO sync_accounts(account) VALUES (?)').run(s.account);
      const old=this.db.prepare<[string,number],{source_version:number;mode:string}>('SELECT source_version,mode FROM sync_scopes WHERE account=? AND warehouse=?').get(s.account,s.warehouse);
      if(old && source.version<=old.source_version)return;
      const targets=new Map(input.targets.map(t=>[t.chrtId,t.amount]));
      const rows=this.db.prepare<[string,number],Row>('SELECT * FROM sync_positions WHERE account=? AND warehouse=?').all(s.account,s.warehouse);
      if(input.complete)for(const row of rows)if(!targets.has(row.chrt_id))targets.set(row.chrt_id,0);
      const previous=new Map(rows.map(r=>[r.chrt_id,r]));
      const provenance=new Map(input.targets.filter(t=>t.origins!==undefined).map(t=>[t.chrtId,t.origins!]));
      const addOrigin=this.db.prepare('INSERT OR IGNORE INTO sync_position_origins VALUES (?,?,?)');
      const deleteOrigins=this.db.prepare('DELETE FROM sync_position_origins WHERE position_id=?');
      const updateOrigin=this.db.prepare('UPDATE sync_positions SET origin_json=?,origin_version=? WHERE id=?');
      const saveOrigins=(id:number,refs:Origin[]|undefined,row?:Row)=>{if(refs===undefined)return;
        const encoded=JSON.stringify(refs);if(row?.origin_json!==encoded){
          if(row)deleteOrigins.run(id);
          for(const ref of refs)addOrigin.run(id,ref.barcode,ref.line);
        }
        updateOrigin.run(encoded,source.version,id);
      };
      if(!input.complete)for(const row of rows)if(!targets.has(row.chrt_id))this.db.prepare("UPDATE sync_positions SET revision=revision+1,state=CASE WHEN state='confirmed' THEN state ELSE 'wait_source' END,hold_at=?,error='source_position_unusable' WHERE id=?").run(Date.parse(source.generatedAt),row.id);
      const insert=this.db.prepare("INSERT INTO sync_positions(account,warehouse,chrt_id,amount,revision,source_version,source_time,cause,state,queued_at) VALUES (?,?,?,?,1,?,?,'source','verify',?)");
      const update=this.db.prepare("UPDATE sync_positions SET amount=?,revision=revision+1,source_version=?,source_time=?,cause='source',state=?,writes=?,probes=?,hold_at=?,next_at=?,queued_at=?,error=? WHERE id=?");
      for(const [id,amount] of targets) {
        const row=previous.get(id);
        if(!row){const result=insert.run(s.account,s.warehouse,id,amount,source.version,source.generatedAt,now);saveOrigins(Number(result.lastInsertRowid),provenance.get(id));changed++;continue;}
        const different=amount!==row.amount || row.cause!=='source';
        const newerThanHold=row.hold_at!==null && Date.parse(source.generatedAt)>row.hold_at;
        const heldIncrease=row.hold_at!==null&&!newerThanHold&&(row.observed_amount===null||amount>row.observed_amount);
        const reset=different || row.state==='wait_source'&&newerThanHold;
        let state=row.state;
        if(reset)state=row.risk?'verify':row.confirmed_amount===amount&&row.observed_amount===amount&&row.state!=='wait_source'?'confirmed':'ready';
        if(reset&&heldIncrease)state='wait_source';
        if(row.active_attempt && state==='confirmed')state='verify';
        update.run(amount,source.version,source.generatedAt,state,reset?0:row.writes,reset?0:row.probes,reset&&!heldIncrease?null:row.hold_at,reset?0:row.next_at,now,heldIncrease?row.error:reset?null:row.error,row.id);
        saveOrigins(row.id,provenance.get(id),row);
        if(reset && state!=='confirmed')changed++;
      }
      this.db.prepare("INSERT INTO sync_scopes(account,warehouse,source_version,source_time,import_id,mode,plan_run_id) VALUES (?,?,?,?,?,'fresh',?) ON CONFLICT(account,warehouse) DO UPDATE SET source_version=excluded.source_version,source_time=excluded.source_time,import_id=excluded.import_id,mode='fresh',plan_run_id=excluded.plan_run_id")
        .run(s.account,s.warehouse,source.version,source.generatedAt,source.importId,source.planRunId??null);
    }).immediate();
    return changed;
  }
  stale(s:SyncScope,now:number,maxAge:number):boolean {
    let stale=false;
    this.db.transaction(()=>{
      const row=this.db.prepare<[string,number],{source_time:string;mode:string}>('SELECT source_time,mode FROM sync_scopes WHERE account=? AND warehouse=?').get(s.account,s.warehouse);
      if(!row || now-Date.parse(row.source_time)<maxAge)return;
      stale=true;if(row.mode==='stale')return;
      this.db.prepare("UPDATE sync_scopes SET mode='stale' WHERE account=? AND warehouse=?").run(s.account,s.warehouse);
      this.db.prepare("UPDATE sync_positions SET amount=0,revision=revision+1,cause='stale_zero',state=CASE WHEN risk=1 OR active_attempt IS NOT NULL THEN 'verify' WHEN confirmed_amount=0 AND observed_amount=0 THEN 'confirmed' ELSE 'ready' END,writes=0,probes=0,next_at=0,queued_at=?,hold_at=NULL,error=NULL WHERE account=? AND warehouse=?")
        .run(now,s.account,s.warehouse);
    }).immediate();return stale;
  }
  claim(s:SyncScope,now:number,cutoff:number,size:number,createId:()=>string,runId?:string):QueueClaim[] {
    const claims:QueueClaim[]=[];
    this.db.transaction(()=>{
      const gate=this.db.prepare<[string],{paused:number;cooldown_until:number}>('SELECT paused,cooldown_until FROM sync_accounts WHERE account=?').get(s.account);
      if(!gate || gate.paused || gate.cooldown_until>now)return;
      const rows=this.db.prepare<[string,number,number,number,number],Row>("SELECT * FROM sync_positions WHERE account=? AND warehouse=? AND active_attempt IS NULL AND state IN ('ready','verify') AND next_at<=? AND queued_at<=? ORDER BY amount=0 DESC,state='verify' DESC,id LIMIT ?").all(s.account,s.warehouse,now,cutoff,size);
      const operation=rows[0]?.state==='ready'?'put':'read';
      for(const row of rows) {
        if((row.state==='ready'?'put':'read')!==operation)continue;
        const attempt=createId();
        this.db.prepare('INSERT INTO sync_attempts(id,position_id,revision,source_version,amount,operation,started_at,run_id,origins,origin_version) VALUES (?,?,?,?,?,?,?,?,?,?)').run(attempt,row.id,row.revision,row.source_version,row.amount,operation,now,runId??null,row.origin_json,row.origin_version);
        this.db.prepare('UPDATE sync_positions SET active_attempt=?,last_attempt=? WHERE id=?').run(attempt,attempt,row.id);
        claims.push({account:s.account,warehouse:s.warehouse,id:row.id,chrtId:row.chrt_id,amount:row.amount,revision:row.revision,sourceVersion:row.source_version,sourceTime:row.source_time,cause:row.cause,operation,attempt,risk:!!row.risk,writes:row.writes,probes:row.probes});
      }
    }).immediate();return claims;
  }
  private current(c:QueueClaim):Row|undefined {return this.db.prepare<[number],Row>('SELECT * FROM sync_positions WHERE id=?').get(c.id);}
  private appendFailure(c:QueueClaim,f:WbFailure,rejected=false):void {
    const attempt=this.db.prepare<[string],{run_id:string|null;origins:string|null;origin_version:number|null}>('SELECT run_id,origins,origin_version FROM sync_attempts WHERE id=?').get(c.attempt);
    if(!attempt?.run_id)return;
    const refs=attempt.origins?JSON.parse(attempt.origins) as Origin[]:[];
    const records=refs.length?refs:[null];
    const exists=this.db.prepare("SELECT ordinal FROM run_issues WHERE run_id=? AND json_extract(issue,'$.stage')='wb' AND json_extract(issue,'$.chrtId')=? AND json_extract(issue,'$.code')=? AND json_extract(issue,'$.barcode') IS ? AND json_extract(issue,'$.line') IS ? LIMIT 1");
    for(const ref of records){const prior=exists.get(attempt.run_id,c.chrtId,f.code,ref?.barcode??null,ref?.line??null) as {ordinal:number}|undefined;if(prior){if(rejected)this.db.prepare("UPDATE run_issues SET issue=json_set(issue,'$.rejected',json('true')) WHERE run_id=? AND ordinal=?").run(attempt.run_id,prior.ordinal);continue;}
      const n=this.db.prepare<[string],{n:number}>('SELECT coalesce(max(ordinal),-1)+1 n FROM run_issues WHERE run_id=?').get(attempt.run_id)!.n;
      this.db.prepare('INSERT INTO run_issues VALUES (?,?,?)').run(attempt.run_id,n,JSON.stringify({code:f.code,stage:'wb',chrtId:c.chrtId,rejected,...(attempt.origin_version===null?{}:{sourceVersion:attempt.origin_version}),...(ref?{barcode:ref.barcode,line:ref.line}:{})}));
    }
  }
  private matches(c:QueueClaim,row:Row|undefined):boolean {return !!row && row.revision===c.revision && row.source_version===c.sourceVersion && row.active_attempt===c.attempt;}
  beginPut(claims:readonly QueueClaim[],now:number,maxAge:number):boolean {
    return this.db.transaction(()=>{
      const first=claims[0];if(!first)return false;
      const gate=this.db.prepare<[string],{paused:number;cooldown_until:number}>('SELECT paused,cooldown_until FROM sync_accounts WHERE account=?').get(first.account);
      if(!gate || gate.paused || gate.cooldown_until>now)return false;
      const published=this.db.prepare<[string,number],{version:number}>("SELECT json_extract(i.source_info,'$.manifest.version') version FROM active_source a JOIN source_imports i ON i.run_id=a.import_id WHERE a.account=? AND a.warehouse=?").get(first.account,first.warehouse);
      const scope=this.applied(first);
      if(claims.some(c=>c.cause==='source')&&published&&scope&&published.version>scope.version)return false;
      for(const c of claims){const row=this.current(c);
        if(!row||!this.matches(c,row)||row.state!=='ready'||row.writes>=5||c.cause==='source'&&now-Date.parse(c.sourceTime)>=maxAge)return false;
        if(row.risk && c.amount!==0 && (row.observed_amount===null || c.amount>row.observed_amount))return false;
      }
      for(const c of claims){this.db.prepare("UPDATE sync_attempts SET sent_at=?,delivery='sending' WHERE id=?").run(now,c.attempt);this.db.prepare('UPDATE sync_positions SET writes=writes+1 WHERE id=?').run(c.id);}
      return true;
    }).immediate();
  }
  pause(account:string,f:WbFailure,now:number):void {
    this.db.prepare('INSERT OR IGNORE INTO sync_accounts(account) VALUES (?)').run(account);
    if(f.kind==='auth'||f.kind==='rate_limit'&&f.code==='retry_delay_out_of_range')this.db.prepare('UPDATE sync_accounts SET paused=1,error=? WHERE account=?').run(f.code,account);
    if(f.kind==='rate_limit')this.db.prepare('UPDATE sync_accounts SET cooldown_until=MAX(cooldown_until,?),error=? WHERE account=?').run(f.retryAt?Date.parse(f.retryAt):now+60000,f.code,account);
  }
  delivery(claims:readonly QueueClaim[],result:'accepted'|'unknown'|'rejected'|'deferred'|'not_sent',failure:WbFailure|undefined,now:number,delay:number):void {
    this.db.transaction(()=>{
      for(const c of claims){const row=this.current(c);const sent=this.db.prepare<[string],{sent_at:number|null}>('SELECT sent_at FROM sync_attempts WHERE id=?').get(c.attempt)?.sent_at;
        const outcome=sent===null||sent===undefined?'not_sent':result;
        if(failure&&outcome!=='not_sent')this.appendFailure(c,failure,outcome==='rejected'&&failure.kind==='data');
        this.db.prepare('UPDATE sync_attempts SET delivery=?,error=?,finished_at=?,resolved=? WHERE id=?').run(outcome,failure?.code??null,now,outcome==='unknown'?0:1,c.attempt);
        if(failure)this.pause(c.account,failure,now);
        if(outcome==='accepted'||outcome==='unknown') {
          if(outcome==='unknown')this.db.prepare('UPDATE sync_positions SET risk=1 WHERE id=?').run(c.id);
          continue; // Keep the lease through the separate readback.
        }
        if(!row || row.active_attempt!==c.attempt)continue;
        let state:PositionState=row.state;
        if(this.matches(c,row))state=outcome==='rejected'&&failure?.kind==='data'?'data_error':row.writes>=5?'exhausted':'ready';
        this.db.prepare('UPDATE sync_positions SET active_attempt=NULL,state=?,next_at=?,error=? WHERE id=? AND active_attempt=?').run(state,now+delay,failure?.code??null,c.id,c.attempt);
      }
    }).immediate();
  }
  observeBatch(items:readonly {claim:QueueClaim;value:Observation|undefined;delay:number}[],now:number,afterPut:boolean):number[] {
    return this.db.transaction(()=>{const confirmed:number[]=[];for(const item of items)if(this.observe(item.claim,item.value,now,item.delay,afterPut))confirmed.push(item.claim.chrtId);return confirmed;}).immediate();
  }
  observe(c:QueueClaim,value:Observation|undefined,now:number,delay:number,afterPut:boolean):boolean {
    let confirmed=false;
    this.db.transaction(()=>{
      this.db.prepare("UPDATE sync_attempts SET observed=?,finished_at=?,verification='superseded',match_kind=NULL WHERE id=?").run(value?.amount??null,now,c.attempt);
      if(value)this.db.prepare("UPDATE sync_attempts SET resolved=1 WHERE position_id=? AND operation='put' AND delivery='unknown' AND amount=?").run(c.id,value.amount);
      const risk=this.db.prepare<[number],{n:number}>("SELECT count(*) n FROM sync_attempts WHERE position_id=? AND operation='put' AND delivery IN ('sending','unknown') AND resolved=0").get(c.id)?.n??0;
      const row=this.current(c);if(!row || row.active_attempt!==c.attempt)return;
      if(!this.matches(c,row)) {
        this.db.prepare("UPDATE sync_positions SET active_attempt=NULL,risk=?,state=CASE WHEN ?=1 THEN 'verify' ELSE state END WHERE id=? AND active_attempt=?").run(risk?1:0,risk?1:0,c.id,c.attempt);return;
      }
      const verification=!value?'missing':value.amount===row.amount?'matched':'mismatch';
      let kind:string|null=null;
      if(verification==='matched'){
        const put=this.db.prepare<[number,number,number,number],{delivery:string}>("SELECT delivery FROM sync_attempts WHERE position_id=? AND revision=? AND source_version=? AND amount=? AND operation='put' AND sent_at IS NOT NULL AND delivery IN ('accepted','unknown','sending') ORDER BY sent_at DESC,rowid DESC LIMIT 1").get(c.id,c.revision,c.sourceVersion,c.amount);
        kind=put?put.delivery==='accepted'?'confirmed_change':'unknown_match':'matched';
      }
      this.db.prepare('UPDATE sync_attempts SET verification=?,match_kind=? WHERE id=?').run(verification,kind,c.attempt);
      const probes=row.probes+(afterPut||row.risk||row.writes>0?1:0);let state:PositionState;let hold:number|null=row.hold_at;let error:string|null=null;
      if(!value){state=!afterPut&&!risk&&row.writes===0&&row.hold_at===null?'ready':probes>=5?'exhausted':'verify';error='observation_missing';}
      else if(value.amount===row.amount){confirmed=true;state=risk?(probes>=5?'exhausted':'verify'):'confirmed';
        this.db.prepare('UPDATE sync_positions SET confirmed_amount=?,confirmed_revision=?,confirmed_source_version=?,confirmed_at=? WHERE id=?').run(value.amount,c.revision,c.sourceVersion,now,c.id);
      } else if(row.amount<value.amount || row.amount===0){state=row.writes>=5?'exhausted':'ready';}
      else if(risk || afterPut || row.hold_at!==null && Date.parse(row.source_time)<=row.hold_at){state='wait_source';hold=now;error=risk?'unknown_increase_held':'possible_order';}
      else state='ready';
      this.db.prepare('UPDATE sync_positions SET state=?,active_attempt=NULL,risk=?,probes=?,hold_at=?,observed_amount=?,observed_at=?,next_at=?,error=? WHERE id=? AND active_attempt=?')
        .run(state,risk?1:0,probes,hold,value?.amount??null,now,state==='ready'&&!afterPut?now:now+delay,error,c.id,c.attempt);
    }).immediate();return confirmed;
  }
  readFailed(claims:readonly QueueClaim[],f:WbFailure,now:number,delay:number):void {
    this.db.transaction(()=>{for(const c of claims){this.pause(c.account,f,now);this.appendFailure(c,f);this.db.prepare("UPDATE sync_attempts SET finished_at=?,error=?,verification='unavailable',match_kind=NULL WHERE id=?").run(now,f.code,c.attempt);
      const row=this.current(c);if(!row||row.active_attempt!==c.attempt)continue;
      this.db.prepare('UPDATE sync_positions SET active_attempt=NULL,state=?,probes=probes+1,next_at=?,error=? WHERE id=? AND active_attempt=?').run(this.matches(c,row)?row.probes+1>=5?'exhausted':'verify':row.state,now+delay,f.code,c.id,c.attempt);
    }}).immediate();
  }
  summary(s:SyncScope):QueueSummary {
    const result:QueueSummary={ready:0,verify:0,confirmed:0,wait_source:0,data_error:0,exhausted:0,active:0,accountPaused:false,cooldownUntil:0,nextAt:null};
    for(const row of this.db.prepare<[string,number],{state:PositionState;n:number;active:number}>('SELECT state,count(*) n,sum(active_attempt IS NOT NULL) active FROM sync_positions WHERE account=? AND warehouse=? GROUP BY state').all(s.account,s.warehouse)){result[row.state]=row.n;result.active+=row.active;}
    const gate=this.db.prepare<[string],{paused:number;cooldown_until:number}>('SELECT paused,cooldown_until FROM sync_accounts WHERE account=?').get(s.account);
    result.accountPaused=!!gate?.paused;result.cooldownUntil=gate?.cooldown_until??0;
    const next=this.db.prepare<[string,number],{n:number|null}>("SELECT min(next_at) n FROM sync_positions WHERE account=? AND warehouse=? AND active_attempt IS NULL AND state IN ('ready','verify')").get(s.account,s.warehouse)?.n;
    result.nextAt=next===undefined||next===null||result.accountPaused?null:Math.max(next,result.cooldownUntil);return result;
  }
  positions(s:SyncScope,limit:number,offset=0,unfinishedOnly=false):QueuePosition[] {return this.db.prepare<[string,number,number,number],Row>("SELECT * FROM sync_positions WHERE account=? AND warehouse=?"+(unfinishedOnly?" AND state<>'confirmed'":"")+' ORDER BY id LIMIT ? OFFSET ?').all(s.account,s.warehouse,limit,offset).map(r=>({id:r.id,chrtId:r.chrt_id,amount:r.amount,revision:r.revision,sourceVersion:r.source_version,state:r.state,confirmedAmount:r.confirmed_amount,observedAmount:r.observed_amount,lastAttempt:r.last_attempt,error:r.error}));}
  reconcile(s:SyncScope,positions:readonly QueuePosition[],values:readonly Observation[],now:number):void {
    const map=new Map(values.map(v=>[v.chrtId,v.amount]));this.db.transaction(()=>{for(const p of positions){const value=map.get(p.chrtId);if(value===undefined)continue;
      this.db.prepare("UPDATE sync_positions SET observed_amount=?,observed_at=?,state=CASE WHEN active_attempt IS NOT NULL THEN state WHEN ?>amount AND state NOT IN ('data_error','exhausted') THEN 'ready' WHEN ?<amount THEN 'wait_source' ELSE state END,hold_at=CASE WHEN ?<amount THEN ? ELSE hold_at END,queued_at=CASE WHEN state='confirmed' AND ?>amount THEN ? ELSE queued_at END,next_at=0,error=CASE WHEN ?<amount THEN 'possible_order' ELSE error END WHERE id=? AND revision=? AND account=? AND warehouse=?")
        .run(value,now,value,value,value,now,value,now,value,p.id,p.revision,s.account,s.warehouse);
    }}).immediate();
  }
  unblock(s:SyncScope,now:number,chrtId?:number):void {
    this.db.transaction(()=>{
      if(chrtId===undefined){this.db.prepare('UPDATE sync_accounts SET paused=0,error=NULL WHERE account=?').run(s.account);}
      else {
      const active=this.db.prepare<[string,number,number],{active_attempt:string|null}>('SELECT active_attempt FROM sync_positions WHERE account=? AND warehouse=? AND chrt_id=?').get(s.account,s.warehouse,chrtId);
      if(!active||active.active_attempt!==null)return;
      this.db.prepare("UPDATE sync_attempts SET resolved=1 WHERE position_id IN (SELECT id FROM sync_positions WHERE account=? AND warehouse=? AND chrt_id=?)").run(s.account,s.warehouse,chrtId);
      this.db.prepare("UPDATE sync_positions SET state='verify',risk=0,writes=0,probes=0,next_at=0,error=NULL,hold_at=NULL WHERE account=? AND warehouse=? AND chrt_id=? AND active_attempt IS NULL").run(s.account,s.warehouse,chrtId);
      }
      this.db.prepare('INSERT INTO sync_actions(account,warehouse,chrt_id,action,at) VALUES (?,?,?,?,?)').run(s.account,s.warehouse,chrtId??null,chrtId===undefined?'resume_auth':'operator_retry',now);
    }).immediate();
  }
  recover(now:number):void {
    this.db.transaction(()=>{
      this.db.prepare("UPDATE sync_attempts SET delivery='unknown',finished_at=?,resolved=0 WHERE delivery='sending'").run(now);
      this.db.prepare("UPDATE sync_positions SET active_attempt=NULL,state='verify',risk=CASE WHEN EXISTS(SELECT 1 FROM sync_attempts a WHERE a.position_id=sync_positions.id AND a.operation='put' AND a.delivery='unknown' AND a.resolved=0) THEN 1 ELSE risk END,next_at=0 WHERE active_attempt IS NOT NULL").run();
    }).immediate();
  }
}
