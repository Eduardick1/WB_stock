/** Test-only process harness; no shutdown HTTP endpoint is added to the service. */
import { createApplication } from '../src/bootstrap.js';
import { loadSettings } from '../src/infrastructure/config.js';
import { AppError, errorCode, isRecord } from '../src/domain/model.js';
import type { SourceReader } from '../src/application/ports.js';
import pino from 'pino';

const source: SourceReader = { read: async(_path,signal)=>new Promise((_resolve,reject)=>{
  if(signal.aborted)reject(new AppError('interrupted'));else signal.addEventListener('abort',()=>reject(new AppError('interrupted')),{once:true});
}) };
async function main() {
  const settings=loadSettings();const app=createApplication(settings,{logger:pino({enabled:false}),...(process.env['TEST_SLOW_SOURCE']==='true'?{source}:{})});
  const address=await app.listen();process.send?.({type:'ready',address});
  process.on('message',message=>{if(isRecord(message)&&message['type']==='shutdown')void app.close().then(()=>{process.send?.({type:'closed'},()=>process.disconnect?.());process.exitCode=0;}).catch(()=>{process.exitCode=1;process.disconnect?.();});});
}
void main().catch(error=>{process.send?.({type:'error',code:errorCode(error)});process.exitCode=1;process.disconnect?.();});
