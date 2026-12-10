import { setTimeout as delay } from 'node:timers/promises';
import type { Sleep } from './wb-http.js';

export interface RuntimeTimer { cancel():void; }
export interface RuntimeClock {
  now():Date; monotonic():number; sleep:Sleep;
  timer(callback:()=>void,ms:number,repeat?:boolean):RuntimeTimer;
}
export const realClock:RuntimeClock={
  now:()=>new Date(),monotonic:()=>performance.now(),
  sleep:async(ms,signal)=>{await delay(ms,undefined,{signal});},
  timer:(callback,ms,repeat=false)=>{const handle=repeat?setInterval(callback,ms):setTimeout(callback,ms);handle.unref();return {cancel:()=>{if(repeat)clearInterval(handle);else clearTimeout(handle);}};}
};
