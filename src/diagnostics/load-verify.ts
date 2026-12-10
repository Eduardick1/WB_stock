import assert from 'node:assert/strict';
import { readFileSync,readdirSync,writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import Database from 'better-sqlite3';
import { chromium } from 'playwright-core';
import { ROOT } from '../infrastructure/config.js';
import { generateLoad } from './load-data.js';
import type { ManagerSnapshot } from '../domain/manager.js';

export async function verifyLoadSnapshots(base=resolve(ROOT,'.local/evidence/load')){
  let browser:Awaited<ReturnType<typeof chromium.launch>>|undefined;
  const results:unknown[]=[];
  try{
    try{browser=await chromium.launch({channel:'msedge',headless:true});}catch{browser=await chromium.launch({channel:'chrome',headless:true});}
    const page=await browser.newPage();let unexpectedRequests=0;let pageErrors=0;page.on('request',()=>unexpectedRequests++);page.on('pageerror',()=>pageErrors++);
    for(const name of readdirSync(resolve(base,'cases'))){
      const caseRoot=resolve(base,'cases',name);const result=JSON.parse(readFileSync(resolve(caseRoot,'result.json'),'utf8')) as {id:string;size:number;percent:number;seed:number;artifacts?:string;cold:boolean};const root=result.artifacts??caseRoot;
      const data=generateLoad(result.size,result.percent,result.seed);const manager=JSON.parse(readFileSync(resolve(root,'manager.json'),'utf8')) as ManagerSnapshot;
      const db=new Database(resolve(root,'state.sqlite3'),{readonly:true});
      try{const rows=db.prepare('SELECT chrt_id,amount,observed_amount,state FROM sync_positions WHERE account=? AND warehouse=1 ORDER BY chrt_id').all('load-account') as {chrt_id:number;amount:number;observed_amount:number;state:string}[];
        assert.equal(rows.length,result.size);for(const row of rows){assert.equal(row.amount,data.target[row.chrt_id-1]);assert.equal(row.observed_amount,row.amount);assert.equal(row.state,'confirmed');}
        for(const position of manager.positions.items){assert.equal(position.amount,data.target[position.chrtId-1]);assert.equal(position.observedAmount,position.amount);assert.equal(position.state,'confirmed');}
      }finally{db.close();}
      await page.setContent(readFileSync(resolve(root,'manager.html'),'utf8'));
      const rendered=await page.locator('[data-position-row]').evaluateAll(rows=>rows.map(row=>{const cells=row.querySelectorAll('td,th');return {chrtId:Number(cells[1]!.textContent),amount:Number(cells[2]!.textContent),observedAmount:Number(cells[3]!.textContent)};}));
      assert.deepEqual(rendered,manager.positions.items.map(p=>({chrtId:p.chrtId,amount:p.amount,observedAmount:p.observedAmount})));
      assert.equal(manager.positions.total,result.size);assert.equal(manager.queue.confirmed,result.size);assert.equal(rendered.length,50);
      results.push({id:result.id,sqlitePositions:result.size,managerTotal:manager.positions.total,comparedRenderedPositions:rendered.length,passed:true});
    }
    assert.equal(results.length,72);assert.equal(unexpectedRequests,0);assert.equal(pageErrors,0);
    writeFileSync(resolve(base,'consistency.json'),JSON.stringify({status:'ok',cases:72,results,unexpectedRequests,pageErrors},null,2));
    console.log(JSON.stringify({status:'ok',cases:72,renderedPositions:72*50,unexpectedRequests,pageErrors}));
  }finally{await browser?.close();}
}
if(import.meta.main)await verifyLoadSnapshots();
