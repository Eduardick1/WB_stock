import { setTimeout as delay } from 'node:timers/promises';
import type { RuntimeClock,RuntimeTimer } from '../infrastructure/runtime.js';
import { AppError } from '../domain/model.js';

interface Scheduled {at:number;callback:()=>void;repeat:number;cancelled:boolean;sleep:boolean;}
/** Discrete shared clock: concurrent sleeps are deadlines, never summed durations. */
export class LoadClock implements RuntimeClock {
  private elapsed=0;private tasks:Scheduled[]=[];private stopped=false;
  active=0;io=0;externalWait=false;waits:number[]=[];
  constructor(private readonly epoch:number){}
  now=()=>new Date(this.epoch+this.elapsed);
  monotonic=()=>this.elapsed;
  timer=(callback:()=>void,ms:number,repeat=false):RuntimeTimer=>this.add(callback,ms,repeat?ms:0,false);
  private add(callback:()=>void,ms:number,repeat:number,sleep:boolean):RuntimeTimer {
    const task:Scheduled={at:this.elapsed+Math.max(ms,0),callback,repeat,cancelled:false,sleep};this.tasks.push(task);return {cancel:()=>{task.cancelled=true;}};
  }
  sleep=async(ms:number,signal:AbortSignal)=>{
    if(signal.aborted)throw new AppError('interrupted');this.waits.push(ms);
    await new Promise<void>((resolve,reject)=>{
      const abort=()=>{timer.cancel();reject(new AppError('interrupted'));};
      const timer=this.add(()=>{signal.removeEventListener('abort',abort);resolve();},ms,0,true);signal.addEventListener('abort',abort,{once:true});
    });
  };
  stop(){this.stopped=true;}
  async pump(){
    while(!this.stopped){
      // Real socket/filesystem work gets its event-loop turn before another virtual deadline.
      await delay(1);
      this.tasks=this.tasks.filter(t=>!t.cancelled);
      if(this.externalWait||this.io)continue;
      if(this.active&&!this.tasks.some(t=>t.sleep))continue;
      this.tasks.sort((a,b)=>a.at-b.at);const next=this.tasks.shift();if(!next)continue;
      this.elapsed=Math.max(this.elapsed,next.at);
      if(next.repeat){next.at+=next.repeat;this.tasks.push(next);}else next.cancelled=true;
      next.callback();
    }
  }
}
// uv_hrtime is a system-wide monotonic counter; unlike performance.timeOrigin it
// does not introduce separate wall-clock alignment errors between child processes.
export const realStamp=()=>Number(process.hrtime.bigint())/1e6;
