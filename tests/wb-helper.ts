import type { Logger } from 'pino';
import { createWbSimulator } from '../src/diagnostics/wb-simulator.js';
import { ReadOnlyWbClient, RateLimiter } from '../src/infrastructure/wb-client.js';
import { WbStockWriter } from '../src/infrastructure/wb-stock-writer.js';
import type { WbClientOptions } from '../src/infrastructure/wb-http.js';
import { settings } from './helpers.js';

export async function wbHarness(root: string, options: Parameters<typeof createWbSimulator>[0] = {}, logger?: Logger) {
  const simulator=createWbSimulator(options); await simulator.start();
  let elapsed=0; const waits:number[]=[];
  const config=settings(root);
  const clientOptions:WbClientOptions={transport:simulator.transport,clock:()=>elapsed,now:()=>new Date(Date.UTC(2026,11,10)+elapsed),
    pause:async ms=>{waits.push(ms);elapsed+=ms;},
    limits:{content:new RateLimiter(80,5,()=>elapsed,async ms=>{waits.push(ms);elapsed+=ms;}),marketplace:new RateLimiter(300,20,()=>elapsed,async ms=>{waits.push(ms);elapsed+=ms;})},
    ...(logger?{logger}:{}),
  };
  return {simulator,config,waits,clientOptions,reader:new ReadOnlyWbClient(config,simulator.token,clientOptions),writer:new WbStockWriter(config,simulator.token,clientOptions),advance:(ms:number)=>{elapsed+=ms;},now:clientOptions.now!,close:()=>simulator.close()};
}
