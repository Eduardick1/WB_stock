import Fastify from 'fastify';
import type { Logger } from 'pino';
import { EventEmitter, once } from 'node:events';
import { AppError, isRecord } from '../domain/model.js';
import type { Catalog, WarehouseInfo } from '../domain/model.js';
import { API_URLS } from '../infrastructure/config.js';
import { redact, registerSecret, writeJson } from '../infrastructure/safety.js';

export const SIMULATOR_TOKEN = 'local-synthetic-wb-token';
export interface SimFault {
  method: 'GET' | 'POST' | 'PUT'; path: string; status?: number; headers?: Record<string,string>;
  body?: unknown; raw?: string; drop?: boolean; hold?: boolean; apply?: boolean; ignoreWrite?: boolean; applyAfterRelease?: boolean; applyIds?: number[];
}
export interface SimRequest { method: string; path: string; body: unknown; authenticated: boolean; contentType: string | undefined;
  realAt:number;finishedRealAt?:number;logicalAt:number|null;status?:number;purpose:string|null;requestId:string|null; }
export function catalogPages(catalog: Catalog): unknown[] {
  const pages: unknown[] = [];
  for (let i=0;i<catalog.sizes.length;i+=100) {
    const sizes=catalog.sizes.slice(i,i+100);
    pages.push({cards:sizes.map(s=>({nmID:s.chrtId,sizes:[{chrtID:s.chrtId,skus:s.barcodes}]})),cursor:{total:sizes.length,updatedAt:catalog.fetchedAt,nmID:sizes.at(-1)?.chrtId}});
  }
  if (!pages.length || catalog.sizes.length%100 === 0) pages.push({cards:[],cursor:{total:0}});
  return pages;
}
export function createWbSimulator(options: { token?: string; warehouses?: WarehouseInfo[]; pages?: unknown[]; logger?: Logger } = {}) {
  const token=options.token ?? SIMULATOR_TOKEN; registerSecret(token);
  const app=Fastify({logger:false,forceCloseConnections:true,bodyLimit:1024*1024});
  const warehouses=structuredClone(options.warehouses ?? [{id:1,deliveryType:1,isDeleting:false,isProcessing:false},{id:2,deliveryType:1,isDeleting:false,isProcessing:false}]);
  let pages=structuredClone(options.pages ?? [{cards:[{nmID:11,sizes:[{chrtID:101,skus:['00001','00002']}]}],cursor:{total:1}}]);
  const faults: SimFault[]=[]; const requests: SimRequest[]=[]; const inventory=new Map<string,number>();
  const events=new EventEmitter();const held:(()=>void)[]=[];
  let origin=''; let page=0;
  const key=(warehouse:number,id:number)=>warehouse+':'+id;
  function respond(reply: import('fastify').FastifyReply, status: number, body: unknown, fault?: SimFault, onRelease?:()=>void) {
    if (fault?.hold) { reply.hijack();held.push(()=>{onRelease?.();if(!reply.raw.destroyed){reply.raw.writeHead(fault.status??status,fault.headers);reply.raw.end((fault.status??status)===204?undefined:JSON.stringify(fault.body??body));}});return; }
    if (fault?.drop) { reply.hijack(); reply.raw.destroy(); return; }
    reply.code(fault?.status ?? status);
    for (const [name,value] of Object.entries(fault?.headers ?? {})) reply.header(name,value);
    if ((fault?.status ?? status) === 204) return reply.send();
    return fault?.raw === undefined ? reply.send(fault?.body ?? body) : reply.type('application/json').send(fault.raw);
  }
  const handler=async(request:import('fastify').FastifyRequest,reply:import('fastify').FastifyReply)=>{
    const path=request.url; const authenticated=request.headers.authorization === token;
    const record:SimRequest={method:request.method,path,body:redact(request.body),authenticated,contentType:request.headers['content-type'],realAt:Number(process.hrtime.bigint())/1e6,logicalAt:typeof request.headers['x-simulator-time']==='string'?Number(request.headers['x-simulator-time']):null,purpose:typeof request.headers['x-simulator-purpose']==='string'?request.headers['x-simulator-purpose']:null,requestId:typeof request.headers['x-simulator-request-id']==='string'?request.headers['x-simulator-request-id']:null};
    requests.push(record);reply.raw.once('finish',()=>{record.status=reply.raw.statusCode;record.finishedRealAt=Number(process.hrtime.bigint())/1e6;});events.emit('request');
    options.logger?.debug({event:'sim_request',method:request.method,path,authenticated});
    if (!authenticated) return reply.code(401).send({code:'Unauthorized',message:'Synthetic token required'});
    const at=faults.findIndex(f=>f.method===request.method&&f.path===path);
    const fault=at<0?undefined:faults.splice(at,1)[0];
    if (fault && !fault.apply && !fault.ignoreWrite) return respond(reply,200,{},fault);
    if (path==='/api/v3/warehouses') return respond(reply,200,warehouses.map(w=>Object.fromEntries(Object.entries(w).filter(([,value])=>value!==null))),fault);
    if (path==='/content/v2/get/cards/list') {
      const payload=request.body;
      if (!isRecord(payload)||!isRecord(payload['settings'])||!isRecord(payload['settings']['cursor'])||payload['settings']['cursor']['limit']!==100)
        return reply.code(400).send({code:'IncorrectRequestBody'});
      const cursor=payload['settings']['cursor'];
      if (!Object.hasOwn(cursor,'nmID')) page=0;
      return respond(reply,200,pages[page++] ?? {cards:[],cursor:{total:0}},fault);
    }
    const warehouse=Number(request.params && isRecord(request.params) ? request.params['warehouseId'] : NaN);
    const selected=warehouses.find(w=>w.id===warehouse);
    if (!selected) return reply.code(404).send({code:'NotFound'});
    const payload=request.body;
    if (request.method==='POST') {
      if (!isRecord(payload)||!Array.isArray(payload['chrtIds'])||payload['chrtIds'].length>1000||!payload['chrtIds'].every(v=>typeof v==='number'&&Number.isSafeInteger(v)&&v>0))
        return reply.code(400).send({code:'IncorrectRequestBody'});
      return respond(reply,200,{stocks:payload['chrtIds'].filter(id=>inventory.has(key(warehouse,id as number))).map(id=>({chrtId:id,amount:inventory.get(key(warehouse,id as number))}))},fault);
    }
    // Independent wire validation: deliberately do not import the client's validator/serializer.
    if(selected.isDeleting || selected.isProcessing)return reply.code(409).send({code:'StoreIsProcessing'});
    if (!isRecord(payload)||!Object.hasOwn(payload,'stocks')) return respond(reply,204,undefined,fault);
    if (!Array.isArray(payload['stocks'])||payload['stocks'].length<1||payload['stocks'].length>1000) return reply.code(400).send({code:'IncorrectRequestBody'});
    if (payload['stocks'].some(s=>!isRecord(s)||!Object.hasOwn(s,'chrtId')||!Object.hasOwn(s,'amount'))) return respond(reply,204,undefined,fault);
    const ids=new Set<number>();
    for (const entry of payload['stocks']) {
      if (!isRecord(entry)||typeof entry['chrtId']!=='number'||!Number.isSafeInteger(entry['chrtId'])||entry['chrtId']<=0||typeof entry['amount']!=='number'||!Number.isSafeInteger(entry['amount'])||entry['amount']<0||entry['amount']>100000||ids.has(entry['chrtId']))
        return reply.code(400).send({code:'IncorrectParameter'});
      ids.add(entry['chrtId']);
    }
    const apply=()=>{if (!fault?.ignoreWrite) {
      for (const entry of payload['stocks'] as {chrtId:number;amount:number}[]) if(!fault?.applyIds||fault.applyIds.includes(entry.chrtId))inventory.set(key(warehouse,entry.chrtId),entry.amount);
      events.emit('applied');
    }};
    if(!fault?.applyAfterRelease)apply();
    return respond(reply,204,undefined,fault,fault?.applyAfterRelease?apply:undefined);
  };
  app.get('/api/v3/warehouses',handler); app.post('/content/v2/get/cards/list',handler);
  app.post('/api/v3/stocks/:warehouseId',handler); app.put('/api/v3/stocks/:warehouseId',handler);
  return {
    requests, token, address:()=>origin, enqueue:(fault:SimFault)=>faults.push(structuredClone(fault)),
    setPages:(value:unknown[])=>{pages=structuredClone(value);page=0;},
    seed:(warehouse:number,id:number,amount:number)=>inventory.set(key(warehouse,id),amount),
    amount:(warehouse:number,id:number)=>inventory.get(key(warehouse,id)),
    releaseHeld:()=>{const release=held.shift();if(!release)throw new AppError('simulator_no_held_reply');release();},
    waitForRequests:async(method:string,count:number)=>{while(requests.filter(r=>r.method===method).length<count)await once(events,'request',{signal:AbortSignal.timeout(5000)});},
    waitForApply:async()=>{await once(events,'applied',{signal:AbortSignal.timeout(5000)});},
    start:async()=>{origin=await app.listen({host:'127.0.0.1',port:0});return origin;},
    close:async()=>app.close(),
    transport:(async(input,init)=>{
      if (!origin||typeof input!=='string') throw new AppError('simulator_transport_invalid');
      const url=new URL(input);
      if (!Object.values(API_URLS).includes(url.origin)||url.search||url.hash) throw new AppError('simulator_outbound_request_refused');
      return fetch(origin+url.pathname,init);
    }) as typeof fetch,
  };
}
if(import.meta.main) {
  const simulator=createWbSimulator();
  void simulator.start().then(address=>writeJson({event:'simulator_listening',address,evidence:'synthetic_only'})).catch(()=>{process.exitCode=1;});
  const stop=()=>{void simulator.close().then(()=>{process.exitCode=0;});};
  process.once('SIGINT',stop);process.once('SIGTERM',stop);
}
