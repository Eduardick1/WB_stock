import Fastify,{LogController} from 'fastify';
import type { Logger } from 'pino';
import type { ManagerReadPort } from '../application/ports.js';
import type { ManagerQuery } from '../domain/manager.js';
import { renderStatus } from './html.js';
import { isRecord } from '../domain/model.js';
import { redact } from '../infrastructure/safety.js';

type Parameters=Partial<ManagerQuery>&{page?:number};
const positivePage={type:'integer',minimum:1,maximum:100000};
const schema={querystring:{type:'object',additionalProperties:false,properties:{barcode:{type:'string',maxLength:256},state:{type:'string',enum:['all','pending','problems','confirmed']},positionsPage:positivePage,errorsPage:positivePage,runsPage:positivePage,page:positivePage}}};
function query(value:Parameters):ManagerQuery{return {barcode:value.barcode??'',state:value.state??'all',positionsPage:value.positionsPage??1,errorsPage:value.errorsPage??1,runsPage:value.runsPage??value.page??1};}
export function createServer(read:ManagerReadPort,logger:Logger,canWriteWb=false){
  const app=Fastify({loggerInstance:logger,logController:new LogController({disableRequestLogging:true}),forceCloseConnections:true,connectionTimeout:5000,requestTimeout:20000});
  app.get<{Querystring:Parameters}>('/',{schema},async(request,reply)=>reply.type('text/html; charset=utf-8')
    .header('Content-Security-Policy',"default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'")
    .header('X-Content-Type-Options','nosniff').header('Cache-Control','no-store').send(renderStatus(read.read(query(request.query)))));
  app.get<{Querystring:Parameters}>('/api/manager',{schema},async(request,reply)=>reply.header('Cache-Control','no-store').send(redact(read.read(query(request.query)))));
  app.get('/api/status',async(_request,reply)=>reply.header('Cache-Control','no-store').send(redact(read.status())));
  app.get('/healthz',async()=>({status:'ok',storage:'ready',canWriteWb}));
  app.setErrorHandler((error,_request,reply)=>{const invalid=isRecord(error)&&'validation' in error;reply.code(invalid?400:500).send({code:invalid?'invalid_request':'internal_error'});});
  return app;
}
