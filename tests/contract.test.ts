import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Writable } from 'node:stream';
import pino from 'pino';
import { checkOffline } from '../src/diagnostics/check-contract.js';
import { catalogPages } from '../src/diagnostics/wb-simulator.js';
import { RateLimiter, ReadOnlyWbClient, validateCatalogPage, validateStocks, validateWarehouses } from '../src/infrastructure/wb-client.js';
import { WbHttpError, WbHttp } from '../src/infrastructure/wb-http.js';
import { WbStockWriter } from '../src/infrastructure/wb-stock-writer.js';
import { createLogger, redact } from '../src/infrastructure/safety.js';
import { stockBatches } from '../src/domain/stock-batches.js';
import type { StockBatch } from '../src/domain/model.js';
import { InventoryAccumulator } from '../src/domain/inventory.js';
import { buildPlan } from '../src/domain/plan.js';
import { createApplication } from '../src/bootstrap.js';
import { temporary, settings, csv, syntheticToken } from './helpers.js';
import { wbHarness } from './wb-helper.js';

const signal=()=>new AbortController().signal;
const batch=(count=1,amount=7):StockBatch=>({warehouseId:1,stocks:Array.from({length:count},(_,i)=>({chrtId:i+101,amount}))});
const code=(status:number)=>(error:unknown)=>error instanceof WbHttpError&&error.failure.status===status;

test('offline contract uses the HTTP simulator and exercises applied, no-op and lost replies',async()=>{
  const report=await checkOffline();assert.equal(report['evidence'],'local_http_simulator_synthetic_token');assert.equal(report['put'],'accepted');assert.equal(report['no_op'],'mismatch');assert.equal(report['lost_response'],'unknown');assert.equal(report['lost_response_observation'],'matched');
});
test('catalog and inventory identifiers have exact wire casing',()=>{
  assert.throws(()=>validateCatalogPage({cards:[{nmID:1,sizes:[{chrtId:2,skus:['01']}]}],cursor:{total:1}}),/size_schema_mismatch/);
  assert.throws(()=>validateStocks({stocks:[{chrtID:2,amount:1}]}),/stock_schema_mismatch/);
  assert.deepEqual(validateCatalogPage({cards:[{nmID:1,sizes:[{chrtID:2,skus:['eyJ-product']}]}],cursor:{total:1}}).sizes[0]?.barcodes,['eyJ-product']);
  assert.throws(()=>validateCatalogPage({cards:[{nmID:1,sizes:[{chrtID:2,skus:[syntheticToken()]}]}],cursor:{total:1}}),/size_schema_mismatch/);
});
test('duplicate observations, invalid numbers and unknown warehouse flags are explicit',()=>{
  assert.deepEqual(validateStocks({stocks:[{chrtId:2,amount:3},{chrtId:2,amount:3}]}),{observations:[{chrtId:2,amount:3}],duplicates:1});
  assert.throws(()=>validateStocks({stocks:[{chrtId:2,amount:3},{chrtId:2,amount:4}]}),/conflicting_stock_observations/);
  for(const item of [{chrtId:true,amount:1},{chrtId:1,amount:true},{chrtId:9007199254740992,amount:1}])assert.throws(()=>validateStocks({stocks:[item]}),/stock_schema_mismatch/);
  assert.deepEqual(validateWarehouses([{id:1}]),[{id:1,deliveryType:null,isDeleting:null,isProcessing:null}]);
});
test('read-only facade and stock-write transport reject all other operations before HTTP',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    for(const [method,category,path] of [['PUT','marketplace','/api/v3/stocks/1'],['DELETE','marketplace','/api/v3/stocks/1'],['POST','marketplace','/api/v3/warehouses'],['POST','content','/content/v2/cards/update'],['POST','marketplace','/api/v3/stocks/1?x=1']] as const)
      await assert.rejects(h.reader.request(method,category,path,{},signal()),/request_not_in_read_only_allowlist/);
    const http=new WbHttp(h.config,h.simulator.token,'stock-write',h.clientOptions);
    for(const path of ['/api/v3/stocks/2','/api/v3/stocks/1?x=1'])await assert.rejects(http.request('PUT','marketplace',path,{stocks:[]},signal()),/request_not_in_allowlist/);
    assert.equal(h.simulator.requests.length,0);
  }finally{await h.close();}
}));
test('four operations emit expected methods, paths, authorization and absolute JSON',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    await h.reader.readWarehouses(signal());await h.reader.readCatalog(signal());h.simulator.seed(1,101,2);
    assert.deepEqual(await h.reader.readStocks(1,[101],signal()),[{chrtId:101,amount:2}]);
    const result=await h.writer.writeBatch(batch(),signal());assert.equal(result.delivery,'accepted');assert.equal(result.verification,'matched');
    assert.equal(h.simulator.amount(1,101),7);assert.equal(h.simulator.amount(2,101),undefined);
    const put=h.simulator.requests.find(r=>r.method==='PUT');assert.equal(put?.path,'/api/v3/stocks/1');
    assert.deepEqual(put?.body,{stocks:[{chrtId:101,amount:7}]});assert.ok(h.simulator.requests.every(r=>r.authenticated&&r.contentType==='application/json'));
    assert.deepEqual(h.simulator.requests[1]?.body,{settings:{sort:{ascending:true},cursor:{limit:100},filter:{withPhoto:-1}}});
  }finally{await h.close();}
}));
for(const count of [999,1000])test('accepts read/write batch boundary '+count,async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    const data=batch(count);const result=await h.writer.writeBatch(data,signal());assert.equal(result.verification,'matched');assert.equal(result.observations.length,count);
    assert.equal(h.simulator.requests.filter(r=>r.method==='PUT').length,1);
    assert.deepEqual((h.simulator.requests.find(r=>r.method==='PUT')?.body as {stocks:unknown[]}).stocks.length,count);
  }finally{await h.close();}
}));
test('1001 is refused as a single packet and split by the bulk helpers',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    await assert.rejects(h.writer.writeBatch(batch(1001),signal()),/invalid_stock_write_batch/);
    await assert.rejects(h.reader.request('POST','marketplace','/api/v3/stocks/1',{chrtIds:batch(1001).stocks.map(s=>s.chrtId)},signal()),/invalid_stock_read_batch/);
    assert.equal(h.simulator.requests.length,0);
    const packets=stockBatches(batch(1001).stocks.map(s=>({...s,warehouseId:1,current:null})),1);assert.deepEqual(packets.map(p=>p.stocks.length),[1000,1]);
    await h.reader.readStocks(1,batch(1001).stocks.map(s=>s.chrtId),signal());assert.deepEqual(h.simulator.requests.map(r=>(r.body as {chrtIds:number[]}).chrtIds.length),[1000,1]);
    assert.deepEqual(await h.reader.readStocks(1,[],signal()),[]);
  }finally{await h.close();}
}));
test('invalid bodies and mixed warehouse scope fail without HTTP',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    const invalid=[{warehouseId:1,stocks:[]},{warehouseId:1,stocks:[{chrtID:101,amount:1}]},{warehouseId:1,stocks:[{sku:'01',amount:1}]},
      ...[-1,1.5,100001,true,'3',null].map(amount=>({warehouseId:1,stocks:[{chrtId:101,amount}]})),
      {warehouseId:1,stocks:[{chrtId:101,amount:1},{chrtId:101,amount:1}]},{warehouseId:1,stocks:[{chrtId:101,amount:1,warehouseId:2}]}];
    for(const value of invalid)await assert.rejects(h.writer.writeBatch(value as StockBatch,signal()),/invalid_stock_write_batch/);
    await assert.rejects(h.writer.writeBatch({warehouseId:2,stocks:batch().stocks},signal()),/stock_batch_scope_mismatch/);
    assert.throws(()=>stockBatches([{warehouseId:2,chrtId:101,amount:1,current:null}],1),/stock_batch_scope_mismatch/);
    assert.equal(h.simulator.requests.length,0);
    assert.equal((await h.writer.writeBatch(batch(1,100000),signal())).verification,'matched');
    assert.equal((await h.writer.writeBatch(batch(1,0),signal())).verification,'matched');
  }finally{await h.close();}
}));
test('unavailable or unknown warehouse state prevents PUT',async()=>temporary(async root=>{
  for(const warehouse of [{id:1,deliveryType:2,isDeleting:false,isProcessing:false},{id:1,deliveryType:1,isDeleting:true,isProcessing:false},{id:1,deliveryType:1,isDeleting:false,isProcessing:true},{id:1,deliveryType:null,isDeleting:null,isProcessing:null}]){
    const h=await wbHarness(root,{warehouses:[warehouse]});try{assert.equal((await h.writer.writeBatch(batch(),signal())).delivery,'rejected');assert.equal(h.simulator.requests.filter(r=>r.method==='PUT').length,0);}finally{await h.close();}
  }
}));
test('cursor pagination forwards both fields, stops on total and catches repetition',async()=>temporary(async root=>{
  const catalog={fetchedAt:'2026-12-10T00:00:00.000Z',sizes:Array.from({length:201},(_,i)=>({chrtId:i+1,barcodes:[String(i).padStart(8,'0')]}))};
  const pages=catalogPages(catalog);const h=await wbHarness(root,{pages});try{
    assert.equal((await h.reader.readCatalog(signal())).sizes.length,201);
    assert.deepEqual((h.simulator.requests[1]?.body as {settings:{cursor:unknown}}).settings.cursor,{limit:100,updatedAt:catalog.fetchedAt,nmID:100});
    h.simulator.setPages([pages[0],pages[0]]);await assert.rejects(h.reader.readCatalog(signal()),/catalog_cursor_not_progressing/);
    h.simulator.setPages([{cards:[],cursor:{total:1}}]);await assert.rejects(h.reader.readCatalog(signal()),/catalog_total_mismatch/);
    h.simulator.setPages([{cards:[],cursor:{}}]);await assert.rejects(h.reader.readCatalog(signal()),/catalog_total_mismatch/);
  }finally{await h.close();}
}));
test('HTTP catalog drives unknown, ambiguous and equal/conflicting barcode aliases',async()=>temporary(async root=>{
  const h=await wbHarness(root,{pages:[{cards:[{nmID:1,sizes:[{chrtID:101,skus:['00001','00002']},{chrtID:102,skus:['ambiguous']},{chrtID:103,skus:['ambiguous']}]}],cursor:{total:1}}]});try{
    const catalog=await h.reader.readCatalog(signal());
    for(const [rows,expected] of [[['00001;3','00002;3'],1],[['00001;3','00002;4'],0],[['ambiguous;1','unknown;1'],0]] as const){
      const audit=new InventoryAccumulator();rows.forEach((row,i)=>audit.add(row.split(';'),i+2));const plan=buildPlan(audit.finish(),catalog,1,[]);
      assert.equal(plan.targets.length,expected);if(!expected)assert.ok(plan.issues.every(i=>i.line&&i.message));
    }
  }finally{await h.close();}
}));
for(const status of [400,401,403,404,406,409])test('PUT HTTP '+status+' is explicit and never retried',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',status,body:[{code:'SubjectRestriction',message:h.simulator.token,data:[{chrtId:101,amount:1}]}]});
    const result=await h.writer.writeBatch(batch(),signal());assert.equal(result.delivery,'rejected');assert.equal(result.error?.status,status);assert.equal(result.verification,'not_requested');
    assert.ok(!JSON.stringify(result).includes(h.simulator.token));assert.equal(h.simulator.requests.filter(r=>r.method==='PUT').length,1);
    assert.equal(h.simulator.amount(1,101),undefined);
  }finally{await h.close();}
}));
test('read auth, invalid JSON and redirect failures remain sanitized',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    for(const status of [302,401,403]){
      h.simulator.enqueue({method:'GET',path:'/api/v3/warehouses',status,headers:{Location:'https://example.com'},raw:h.simulator.token});
      await assert.rejects(h.reader.readWarehouses(signal()),code(status));
    }
    h.simulator.enqueue({method:'GET',path:'/api/v3/warehouses',status:200,raw:h.simulator.token});
    await assert.rejects(h.reader.readWarehouses(signal()),/invalid_json_response/);
    const wrong=new ReadOnlyWbClient(h.config,'wrong-local-test-token',h.clientOptions);
    await assert.rejects(wrong.readWarehouses(signal()),code(401));
  }finally{await h.close();}
}));
test('temporary read failures have at most five attempts through real sockets',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    for(let i=0;i<5;i++)h.simulator.enqueue({method:'GET',path:'/api/v3/warehouses',drop:true});
    await assert.rejects(h.reader.readWarehouses(signal()),/network_error/);assert.equal(h.simulator.requests.length,5);
    for(let i=0;i<5;i++)h.simulator.enqueue({method:'GET',path:'/api/v3/warehouses',status:503});
    await assert.rejects(h.reader.readWarehouses(signal()),code(503));assert.equal(h.simulator.requests.length,10);
  }finally{await h.close();}
}));
test('429 read backoff respects both headers; write defers and shares the cooldown',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    h.simulator.enqueue({method:'GET',path:'/api/v3/warehouses',status:429,headers:{'X-Ratelimit-Retry':'12','Retry-After':'15'}});
    await h.reader.readWarehouses(signal());assert.ok(h.waits.some(ms=>ms>=15000));
    h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',status:429,headers:{'X-Ratelimit-Retry':'12'}});
    const result=await h.writer.writeBatch(batch(),signal());assert.equal(result.delivery,'deferred');assert.ok(result.error?.retryAt);
    assert.equal(h.simulator.requests.filter(r=>r.method==='PUT').length,1);
    await h.reader.readWarehouses(signal());assert.ok(h.waits.some(ms=>ms>=12000));
    h.simulator.enqueue({method:'GET',path:'/api/v3/warehouses',status:429,headers:{'X-Ratelimit-Retry':'99999999999999999999'}});
    await assert.rejects(h.reader.readWarehouses(signal()),/retry_delay_out_of_range/);
  }finally{await h.close();}
}));
test('lost response after apply and 5xx after apply are unknown, with separate observed match',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    for(const fault of [{drop:true},{status:503}]){
      h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',apply:true,...fault});
      const result=await h.writer.writeBatch(batch(),signal());assert.equal(result.delivery,'unknown');assert.equal(result.verification,'matched');assert.equal(h.simulator.amount(1,101),7);
    }
    assert.equal(h.simulator.requests.filter(r=>r.method==='PUT').length,2);
  }finally{await h.close();}
}));
test('204 without change and missing readback never claim confirmation or resend',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    h.simulator.seed(1,101,2);h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',ignoreWrite:true});
    const result=await h.writer.writeBatch(batch(),signal());assert.equal(result.delivery,'accepted');assert.equal(result.verification,'mismatch');assert.equal(h.simulator.amount(1,101),2);
    h.simulator.enqueue({method:'POST',path:'/api/v3/stocks/1',body:{stocks:[]}});
    const zero=await h.writer.writeBatch(batch(1,0),signal());assert.equal(zero.delivery,'accepted');assert.equal(zero.verification,'mismatch');
    assert.equal(h.simulator.requests.filter(r=>r.method==='PUT').length,2);
  }finally{await h.close();}
}));
test('simulator reproduces wrong field name 204 independently of the client validator',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    h.simulator.seed(1,101,2);
    const response=await h.simulator.transport(h.config.urls.marketplace+'/api/v3/stocks/1',{method:'PUT',headers:{Authorization:h.simulator.token,'Content-Type':'application/json'},body:JSON.stringify({stocks:[{chrtID:101,amount:7}]})});
    assert.equal(response.status,204);assert.equal(h.simulator.amount(1,101),2);
  }finally{await h.close();}
}));
test('failed readback is unavailable',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    h.simulator.enqueue({method:'POST',path:'/api/v3/stocks/1',status:403});
    const result=await h.writer.writeBatch(batch(),signal());assert.equal(result.delivery,'accepted');assert.equal(result.verification,'unavailable');assert.equal(result.verificationError?.status,403);
  }finally{await h.close();}
}));
test('cancellation after the simulator applies a PUT remains unknown and never resends',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',apply:true,hold:true});
    const applied=h.simulator.waitForApply();const controller=new AbortController();
    const pending=h.writer.writeBatch(batch(),controller.signal);await applied;controller.abort();
    const result=await pending;assert.equal(result.delivery,'unknown');assert.equal(result.verification,'unavailable');assert.equal(h.simulator.amount(1,101),7);
    assert.equal(h.simulator.requests.filter(r=>r.method==='PUT').length,1);
  }finally{await h.close();}
}));
test('rate spacing, 4xx weight and explicit cooldown use injected time',async()=>{
  let now=0;const waits:number[]=[];const limiter=new RateLimiter(60,1,()=>now,async ms=>{waits.push(ms);now+=ms;});
  await limiter.acquire(signal());await limiter.acquire(signal());limiter.penalize();await limiter.acquire(signal());assert.deepEqual(waits,[1000,10000]);
  limiter.cooldown(12000);await limiter.acquire(signal());assert.equal(waits.at(-1),12000);
});
test('structured, string, format, child, exception and binary logs are cleaned at every level',()=>{
  const opaque='opaque-local-canary';const token=syntheticToken();let output='';
  const destination=new Writable({write(chunk,_encoding,callback){output+=String(chunk);callback();}});
  const logger=createLogger({level:'trace',secrets:[opaque,token],destination});
  for(const level of ['trace','debug','info','warn','error','fatal'] as const){
    logger[level]({headers:{Authorization:token},nested:{arbitrary:opaque}},'prefix '+opaque);
    logger[level]('%s %j',opaque,{arbitrary:token});logger[level](new Error(opaque));
  }
  logger.child({arbitrary:opaque,Authorization:token}).debug('child '+token);
  logger.child({}, {serializers:{injected:()=>opaque},msgPrefix:opaque}).debug({injected:'safe'},'message');
  logger.child({arbitrary:opaque}).child({nested:token}).debug('nested');
  logger.setBindings({extra:opaque});logger.debug('bindings');
  const cycle:{self?:unknown;value:string}={value:opaque};cycle.self=cycle;logger.debug(cycle);logger.debug({binary:Buffer.from(opaque)});
  assert.ok(output.includes('[REDACTED]'));assert.ok(!output.includes(opaque));assert.ok(!output.includes(token));assert.ok(output.split('\n').filter(Boolean).every(line=>JSON.parse(line)));
  assert.ok(!JSON.stringify(redact({arbitrary:opaque})).includes(opaque));
});
test('HTTP client debug logs omit token and remote bodies before output',async()=>temporary(async root=>{
  let output='';const logger=createLogger({level:'debug',destination:new Writable({write(chunk,_encoding,cb){output+=String(chunk);cb();}})});
  const h=await wbHarness(root,{token:syntheticToken(),logger},logger);try{
    h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',status:403,body:{message:h.simulator.token,code:h.simulator.token}});
    await h.writer.writeBatch(batch(),signal());assert.ok(!output.includes(h.simulator.token));assert.ok(output.includes('wb_response'));
  }finally{await h.close();}
}));
test('info HTTP events correlate each response with its request and run context',async()=>temporary(async root=>{
  let output='';const logger=createLogger({destination:new Writable({write(chunk,_encoding,cb){output+=String(chunk);cb();}})});
  const h=await wbHarness(root);try{
    const reader=new ReadOnlyWbClient(h.config,h.simulator.token,{...h.clientOptions,logger,context:()=>({runId:'run-synthetic',sourceVersion:7})});await reader.readWarehouses(signal());
    const lines=output.trim().split('\n').map(line=>JSON.parse(line) as Record<string,unknown>);const request=lines.find(line=>line['event']==='wb_request')!;const response=lines.find(line=>line['event']==='wb_response')!;
    assert.ok(request);assert.ok(response);assert.equal(request['runId'],'run-synthetic');assert.equal(request['sourceVersion'],7);assert.equal(response['requestId'],request['requestId']);assert.equal(response['status'],200);assert.ok(Number(response['durationMs'])>=0);assert.ok(!output.includes(h.simulator.token));
  }finally{await h.close();}
}));
test('overlapping bootstrap runs keep distinct log context across a held PUT',async()=>temporary(async root=>{
  let output='';const logger=createLogger({destination:new Writable({write(chunk,_encoding,cb){output+=String(chunk);cb();}})});
  const h=await wbHarness(root);const app=createApplication({...h.config,readsEnabled:true,writesEnabled:true,accountId:'log-test',requestsPerMinute:300,burst:20},{token:h.simulator.token,transport:h.simulator.transport,now:h.now,logger});
  try{
    const path=csv(root,'баркод;остаток\n00001;8\n');const {ready}=await import('./helpers.js');ready(path,{generatedAt:h.now().toISOString()});h.simulator.seed(1,101,1);
    h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',apply:true,hold:true});const applied=h.simulator.waitForApply();const first=app.run('normal','cli');await applied;
    csv(root,'баркод;остаток\n00001;0\n');ready(path,{version:2,generatedAt:h.now().toISOString()});const second=await app.run('normal','timer');h.simulator.releaseHeld();const old=await first;
    const lines=output.trim().split('\n').map(line=>JSON.parse(line) as Record<string,unknown>);const requests=lines.filter(line=>line['event']==='wb_request');assert.ok(requests.some(line=>line['runId']===old.id));assert.ok(requests.some(line=>line['runId']===second.id));
    for(const request of requests){assert.ok(request['runId']===old.id||request['runId']===second.id);assert.equal(request['sourceVersion'],request['runId']===old.id?1:2);const response=lines.find(line=>line['event']==='wb_response'&&line['requestId']===request['requestId']);assert.ok(response);assert.equal(response['runId'],request['runId']);assert.equal(response['sourceVersion'],request['sourceVersion']);}
  }finally{await app.close();await h.close();}
}));
test('content limiter is capped at 80/min and burst 5 independently of Marketplace',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    let now=0;const waits:number[]=[];
    const reader=new ReadOnlyWbClient({...h.config,requestsPerMinute:300,burst:20},h.simulator.token,{transport:h.simulator.transport,clock:()=>now,pause:async ms=>{waits.push(ms);now+=ms;}});
    for(let i=0;i<6;i++)await reader.readCatalog(signal());assert.deepEqual(waits,[750]);
    for(let i=0;i<6;i++)await reader.readWarehouses(signal());assert.deepEqual(waits,[750]);
  }finally{await h.close();}
}));
test('invalid 429 hints defer a write without a readback, HTTP dates are respected for reads',async()=>temporary(async root=>{
  const h=await wbHarness(root);try{
    h.simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',status:429,headers:{'X-Ratelimit-Retry':'-1'}});
    const result=await h.writer.writeBatch(batch(),signal());assert.equal(result.delivery,'deferred');assert.equal(result.error?.code,'retry_delay_out_of_range');
    assert.equal(h.simulator.requests.filter(r=>r.method==='POST').length,0);
    const future=new Date(h.now().getTime()+12000).toUTCString();
    h.simulator.enqueue({method:'GET',path:'/api/v3/warehouses',status:429,headers:{'Retry-After':future}});
    await h.reader.readWarehouses(signal());assert.ok(h.waits.some(ms=>ms>=12000));
  }finally{await h.close();}
}));
test('actual sync caches a full HTTP catalog and retains it after a bad refresh; never PUTs',async()=>temporary(async root=>{
  csv(root);const h=await wbHarness(root);const app=createApplication(h.config,{wb:h.reader,now:h.now,logger:pino({enabled:false})});try{
    await app.run('dry-run','cli');const saved=app.state.loadCatalog();await app.run('normal','timer');
    assert.equal(h.simulator.requests.filter(r=>r.path==='/content/v2/get/cards/list').length,1);
    h.advance(700000);h.simulator.setPages([{cards:[],cursor:{total:1}}]);const run=await app.run('normal','cli');assert.equal(run.status,'failed');assert.deepEqual(app.state.loadCatalog(),saved);
    assert.equal(h.simulator.requests.filter(r=>r.method==='PUT').length,0);
  }finally{await app.close();await h.close();}
}));
