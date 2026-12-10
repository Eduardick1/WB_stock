import { createHash } from 'node:crypto';
import { mkdirSync,writeFileSync,renameSync } from 'node:fs';
import { dirname,resolve } from 'node:path';
import { rename } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { parseArgs } from 'node:util';
import type { SourceManifest } from '../domain/model.js';

export function seededRandom(seed:number):()=>number {
  let state=seed>>>0;
  return ()=>{state=(state+0x6d2b79f5)>>>0;let n=state;n=Math.imul(n^(n>>>15),n|1);n^=n+Math.imul(n^(n>>>7),n|61);return ((n^(n>>>14))>>>0)/4294967296;};
}
export interface LoadData {size:number;seed:number;percent:number;changed:number[];baseline:number[];target:number[];baselineCsv:string;targetCsv:string;pages:unknown[];}
export function generateLoad(size:number,percent:number,seed:number):LoadData {
  if(![3000,10000,100000].includes(size)||![0,1,100].includes(percent)||!Number.isInteger(seed)||seed<0||seed>0xffffffff)throw new Error('invalid_load_parameters');
  const random=seededRandom(seed);const order=Array.from({length:size},(_,i)=>i);
  for(let i=size-1;i>0;i--){const j=Math.floor(random()*(i+1));[order[i],order[j]]=[order[j]!,order[i]!];}
  const changed=order.slice(0,size*percent/100).sort((a,b)=>a-b);const changedSet=new Set(changed);
  const baseline=Array.from({length:size},()=>10+Math.floor(random()*90));const target=baseline.map((v,i)=>v+(changedSet.has(i)?1:0));
  const csv=(values:number[])=>'баркод;остаток\n'+values.map((v,i)=>`${barcode(i)};${v}`).join('\n')+'\n';
  const pages:unknown[]=[];
  for(let offset=0;offset<size;offset+=500){const cards=[];
    for(let i=offset;i<Math.min(size,offset+500);i+=5)cards.push({nmID:i/5+1,sizes:Array.from({length:Math.min(5,size-i)},(_,n)=>({chrtID:i+n+1,skus:[barcode(i+n)]}))});
    pages.push({cards,cursor:{total:cards.length,updatedAt:'2026-12-10T00:00:00.000Z',nmID:Math.min(size,offset+500)/5}});
  }
  pages.push({cards:[],cursor:{total:0}});
  return {size,seed,percent,changed,baseline,target,baselineCsv:csv(baseline),targetCsv:csv(target),pages};
}
export const barcode=(index:number)=>String(index+1).padStart(13,'0');
export const contentHash=(body:string)=>createHash('sha256').update(body,'utf8').digest('hex');
export function publishLoad(path:string,body:string,rows:number,version:number,generatedAt:string):SourceManifest {
  mkdirSync(dirname(path),{recursive:true});
  const manifest:SourceManifest={schemaVersion:1,kind:'full',version,generatedAt,sha256:contentHash(body),bytes:Buffer.byteLength(body),rows};
  writeFileSync(path+'.tmp',body,'utf8');renameSync(path+'.tmp',path);
  writeFileSync(path+'.ready.json.tmp',JSON.stringify(manifest),'utf8');renameSync(path+'.ready.json.tmp',path+'.ready.json');return manifest;
}
/** Windows may temporarily refuse replacement while a consumer has the old file open. */
export async function publishLoadSafely(path:string,body:string,rows:number,version:number,generatedAt:string):Promise<SourceManifest> {
  mkdirSync(dirname(path),{recursive:true});let retries=0;
  const replace=async(target:string,text:string)=>{writeFileSync(target+'.tmp',text,'utf8');
    for(let attempt=0;;attempt++){try{await rename(target+'.tmp',target);return;}catch(error){
      if(attempt>=50||!['EPERM','EBUSY','EACCES'].includes((error as NodeJS.ErrnoException).code??''))throw error;
      retries++;await delay(20);
    }}
  };
  const manifest:SourceManifest={schemaVersion:1,kind:'full',version,generatedAt,sha256:contentHash(body),bytes:Buffer.byteLength(body),rows};
  await replace(path,body);await replace(path+'.ready.json',JSON.stringify(manifest));
  writeFileSync(path+'.publication.json',JSON.stringify({version,retries,publishedAt:new Date().toISOString()}));return manifest;
}
if(import.meta.main){
  const {values}=parseArgs({options:{seed:{type:'string',default:'20261210'},size:{type:'string',default:'3000'},'change-percent':{type:'string',default:'1'},out:{type:'string'}}});
  if(!values.out)throw new Error('load_output_required');
  const data=generateLoad(Number(values.size),Number(values['change-percent']),Number(values.seed));const out=resolve(values.out);mkdirSync(out,{recursive:true});
  writeFileSync(resolve(out,'baseline.csv'),data.baselineCsv);writeFileSync(resolve(out,'target.csv'),data.targetCsv);
  writeFileSync(resolve(out,'scenario.json'),JSON.stringify({schemaVersion:1,size:data.size,seed:data.seed,percent:data.percent,changedIds:data.changed.map(i=>i+1),baseline:data.baseline,target:data.target,pages:data.pages,baselineHash:contentHash(data.baselineCsv),targetHash:contentHash(data.targetCsv)}));
  console.log(JSON.stringify({status:'ok',size:data.size,seed:data.seed,changes:data.changed.length,out}));
}
