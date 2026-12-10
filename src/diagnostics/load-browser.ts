import assert from 'node:assert/strict';
import { mkdirSync,writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { chromium } from 'playwright-core';
import Database from 'better-sqlite3';
import pino from 'pino';
import { createApplication } from '../bootstrap.js';
import { ROOT,loadSettings } from '../infrastructure/config.js';

export async function inspectLoadBrowser(){
  const evidence=resolve(ROOT,'.local/evidence/load');const root=resolve(evidence,'browser');mkdirSync(root,{recursive:true});
  // SQLite backup preserves the completed measurement database and its WAL consistently.
  const original=new Database(resolve(evidence,'cases/real-cli-cold-100000-0/state.sqlite3'),{readonly:true});
  try{await original.backup(resolve(root,'state.sqlite3'));}finally{original.close();}
  const config=loadSettings({root,envFile:false,environ:{STOCKS_CSV_PATH:resolve(root,'absent.csv'),STATE_DB_PATH:resolve(root,'state.sqlite3'),WB_ACCOUNT_ID:'load-account',WB_WAREHOUSE_ID:'1',WB_READS_ENABLED:'false',WB_WRITES_ENABLED:'false',HTTP_HOST:'127.0.0.1',HTTP_PORT:'0'}});
  const app=createApplication(config,{wb:null,logger:pino({enabled:false})});let browser:Awaited<ReturnType<typeof chromium.launch>>|undefined;
  try{
    const address=await app.listen(false);try{browser=await chromium.launch({channel:'msedge',headless:true});}catch{browser=await chromium.launch({channel:'chrome',headless:true});}
    const page=await browser.newPage();let external=0;let pageErrors=0;page.on('pageerror',()=>pageErrors++);page.on('request',r=>{if(!r.url().startsWith(address+'/'))external++;});
    const results:unknown[]=[];
    for(const width of [320,1440]){
      await page.setViewportSize({width,height:1000});const start=performance.now();const response=await page.goto(address);const bytes=(await response!.body()).length;
      assert.equal(await page.locator('[data-position-row]').count(),50);
      const overflow=await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth+1);assert.equal(overflow,false);
      await page.screenshot({path:resolve(root,'manager-'+width+'.png')});results.push({width,domRows:50,bytes,responseMs:performance.now()-start,overflow});
    }
    await page.locator('#barcode').fill('0000000100000');await page.getByRole('button',{name:'Найти',exact:true}).click();assert.equal(await page.locator('[data-position-row]').count(),1);
    assert.ok(await page.locator('[data-position-row]').innerText().then(text=>text.includes('100000')));
    await page.goto(address+'/?positionsPage=2000');assert.equal(await page.locator('[data-position-row]').count(),50);
    assert.equal(external,0);assert.equal(pageErrors,0);
    writeFileSync(resolve(root,'result.json'),JSON.stringify({status:'ok',source:'SQLite backup of completed real-cli-cold-100000-0, no new sync',results,exactSearchRows:1,lastPageRows:50,external,pageErrors},null,2));
    console.log(JSON.stringify({status:'ok',cases:results.length,positions:100000,exactSearchRows:1,lastPageRows:50,external,pageErrors}));
  }finally{await browser?.close();await app.close();}
}
if(import.meta.main)await inspectLoadBrowser();
