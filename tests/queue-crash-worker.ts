// Test-only crash worker. All HTTP is redirected to a parent-owned loopback simulator.
import pino from 'pino';
import { createApplication } from '../src/bootstrap.js';
import { ReadOnlyWbClient } from '../src/infrastructure/wb-client.js';
import { WbStockWriter } from '../src/infrastructure/wb-stock-writer.js';
import { API_URLS } from '../src/infrastructure/config.js';
import { SIMULATOR_TOKEN } from '../src/diagnostics/wb-simulator.js';
import { settings } from './helpers.js';
const root=process.argv[2];const origin=process.argv[3];
if(!root||!origin||!/^http:\/\/127\.0\.0\.1:\d+$/.test(origin))throw new Error('test_worker_arguments');
const config=settings(root,{WB_READS_ENABLED:'true',WB_WRITES_ENABLED:'true',WB_ACCOUNT_ID:'test-account'});
const transport=(async(input,init)=>{
  if(typeof input!=='string')throw new Error('test_transport');
  const url=new URL(input);if(!Object.values(API_URLS).includes(url.origin))throw new Error('test_outbound_refused');
  return fetch(origin+url.pathname,init);
}) as typeof fetch;
const options={transport,now:()=>new Date('2026-12-10T00:00:00.001Z'),maxReadAttempts:1};
const app=createApplication(config,{wb:new ReadOnlyWbClient(config,SIMULATOR_TOKEN,options),sender:new WbStockWriter(config,SIMULATOR_TOKEN,options),now:options.now,logger:pino({enabled:false})});
await app.run('normal','cli');await app.close();
