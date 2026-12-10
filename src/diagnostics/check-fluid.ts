import { chromium } from 'playwright-core';
import { copyFileSync,mkdirSync,mkdtempSync,rmSync,writeFileSync } from 'node:fs';
import { resolve,dirname,join } from 'node:path';
import { tmpdir } from 'node:os';
import pino from 'pino';
import { createApplication } from '../bootstrap.js';
import { ROOT,loadSettings } from '../infrastructure/config.js';
import { CsvSource } from '../infrastructure/csv-source.js';
import { writeJson } from '../infrastructure/safety.js';
import { errorCode } from '../domain/model.js';
import { managerFixtureScope as scope,managerFixtureTime as now,seedManagerFixture } from './manager-fixture.js';
import type { ManagerFixtureState } from './manager-fixture.js';

async function main():Promise<void>{
 const parent=resolve(tmpdir());const root=mkdtempSync(join(parent,'wb-fluid-check-'));
 const artifacts=resolve(ROOT,'.local/evidence');mkdirSync(artifacts,{recursive:true});
 const copied=resolve(root,'source-copy.csv');copyFileSync(resolve(ROOT,'tests/fixtures/source/stocks.csv'),copied);
 const audit=await new CsvSource().read(copied,new AbortController().signal);
 let browser:Awaited<ReturnType<typeof chromium.launch>>|undefined;
 const results:{state:string;width:number;textScale:number;fontPx:number;overflow:boolean;longValueOverflow:boolean;positions:number;errors:number;runs:number}[]=[];
 let keyboard={search:false,pagination:false,tableScroll:false,visibleFocus:false};
 let large:{rowsInDatabase:number;rowsInDom:number;responseBytes:number;responseMs:number;lastPageRows:number;emptyRows:number}|null=null;
 const pageErrors:string[]=[];let externalRequests=0;
 try{
  try{browser=await chromium.launch({channel:'msedge',headless:true});}catch{browser=await chromium.launch({channel:'chrome',headless:true});}
  const page=await browser.newPage();
  page.on('pageerror',()=>pageErrors.push('page_error'));
  page.on('request',r=>{if(!/^http:\/\/127\.0\.0\.1:\d+\//.test(r.url()))externalRequests++;});
  for(const mode of ['first','partial','stale','offline','large','empty'] as (ManagerFixtureState|'empty')[]){
   const dir=resolve(root,mode);mkdirSync(dir);
   const settings=loadSettings({root:dir,environ:{STOCKS_CSV_PATH:'stocks.csv',STATE_DB_PATH:'state.sqlite3',WB_WAREHOUSE_ID:'1',WB_ACCOUNT_ID:scope.account,WB_READS_ENABLED:'false',HTTP_HOST:'127.0.0.1',HTTP_PORT:'0'}});
   const app=createApplication(settings,{wb:null,logger:pino({enabled:false}),now:()=>new Date(now)});
   try{
    seedManagerFixture(app.state,app.queue,mode==='empty'?'partial':mode,mode==='large'?100000:55);
    const address=await app.listen(false);
    const pageUrl=address+(mode==='empty'?'/?barcode=0000000000000':'');
    for(const width of [320,375,768,1440])for(const scale of [1,2]){
     await page.setViewportSize({width,height:1000});await page.goto(pageUrl);
     const base=await page.evaluate(()=>parseFloat(getComputedStyle(document.body).fontSize));
     if(scale===2)await page.evaluate(()=>{document.documentElement.style.fontSize='200%';});
     const measured=await page.evaluate(()=>({fontPx:parseFloat(getComputedStyle(document.body).fontSize),overflow:document.documentElement.scrollWidth>innerWidth+1,longValueOverflow:[...document.querySelectorAll('td')].some(e=>e.scrollWidth>e.clientWidth+1),positions:document.querySelectorAll('[data-position-row]').length,errors:document.querySelectorAll('[data-error-row]').length,runs:document.querySelectorAll('[data-run-row]').length}));
     if(Math.abs(measured.fontPx-base*scale)>.1)throw new Error('text_did_not_double');
     results.push({state:mode,width,textScale:scale,...measured});
     if(mode==='partial'&&scale===1&&(width===320||width===1440)){
      await page.screenshot({path:resolve(artifacts,'fluid-'+width+'.png')});
      await page.locator('#errors').evaluate(e=>e.scrollIntoView({block:'start'}));await page.screenshot({path:resolve(artifacts,'fluid-errors-'+width+'.png')});await page.evaluate(()=>scrollTo(0,0));
     }
     if(mode==='partial'&&width===320&&scale===2)await page.screenshot({path:resolve(artifacts,'fluid-text-200.png')});
    }
    if(mode==='first'&&!await page.getByText('Первый проход ещё не выполнен',{exact:true}).count())throw new Error('first_state_missing');
    if(mode==='stale'&&!await page.getByText(/Выгрузка устарела/).count())throw new Error('stale_state_missing');
    if(mode==='offline'&&!await page.getByText('Обновление не состоялось',{exact:true}).count())throw new Error('offline_state_missing');
    if(mode==='empty'&&!await page.getByText(/Позиции не найдены/).count())throw new Error('empty_state_missing');
    if(mode==='large'){
     await page.setViewportSize({width:1440,height:1000});
     const started=performance.now();const response=await page.goto(address);const body=await response!.body();
     const responseMs=performance.now()-started;const rowsInDom=await page.locator('[data-position-row]').count();
     await page.keyboard.press('Tab');
     keyboard.visibleFocus=await page.evaluate(()=>{const e=document.activeElement;if(!e)return false;const c=getComputedStyle(e);return c.outlineStyle!=='none'&&parseFloat(c.outlineWidth)>0;});
     await page.keyboard.press('Tab');if(await page.locator('#barcode').evaluate(e=>e!==document.activeElement))throw new Error('search_not_keyboard_reachable');
     await page.keyboard.type('1000000099999');await Promise.all([page.waitForURL(u=>u.searchParams.get('barcode')==='1000000099999'),page.keyboard.press('Enter')]);
     keyboard.search=await page.locator('[data-position-row]').count()===1;
     await page.goto(address);
     for(let n=0;n<18;n++){await page.keyboard.press('Tab');if(await page.evaluate(()=>document.activeElement instanceof HTMLAnchorElement&&document.activeElement.href.includes('positionsPage=2')))break;}
     if(!await page.evaluate(()=>document.activeElement instanceof HTMLAnchorElement&&document.activeElement.href.includes('positionsPage=2')))throw new Error('pagination_not_keyboard_reachable');
     await Promise.all([page.waitForURL(u=>u.searchParams.get('positionsPage')==='2'),page.keyboard.press('Enter')]);
     keyboard.pagination=await page.locator('[data-position-row]').first().getByRole('rowheader').innerText()==='51';
     await page.goto(address+'/?positionsPage=2000');const lastPageRows=await page.locator('[data-position-row]').count();
     if(await page.locator('[data-position-row]').last().getByRole('rowheader').innerText()!=='100000')throw new Error('wrong_last_page');
     await page.goto(address+'/?barcode=0000000000000');const emptyRows=await page.locator('[data-position-row]').count();
     if(!await page.getByText(/Позиции не найдены/).count())throw new Error('empty_result_missing');
     large={rowsInDatabase:100000,rowsInDom,responseBytes:body.length,responseMs:Math.round(responseMs),lastPageRows,emptyRows};
     await page.setViewportSize({width:320,height:1000});await page.goto(address);
     for(let n=0;n<18;n++){await page.keyboard.press('Tab');if(await page.evaluate(()=>document.activeElement?.getAttribute('aria-label')==='Позиции: горизонтальная прокрутка'))break;}
     await page.keyboard.press('ArrowRight');await page.waitForFunction(()=>{const e=document.querySelector('[aria-label="Позиции: горизонтальная прокрутка"]');return !!e&&e.scrollLeft>0;},{},{timeout:5000});keyboard.tableScroll=true;
    }
   }finally{await app.close();}
  }
  const ok=results.every(r=>!r.overflow&&!r.longValueOverflow&&r.positions<=50&&r.errors<=50&&r.runs<=20)&&Object.values(keyboard).every(Boolean)&&pageErrors.length===0&&externalRequests===0&&large?.rowsInDom===50&&large.lastPageRows===50&&large.emptyRows===0;
  const evidence={status:ok?'ok':'failed',evidence:'real_headless_browser_synthetic_database_states',fixtureAudit:{rows:audit.rows,candidates:audit.entries.length},results,keyboard,large,pageErrors:pageErrors.length,externalRequests,textEnlargement:'root_font_200_percent_computed_verified',systemBrowserZoom:'not_tested'};
  writeFileSync(resolve(artifacts,'manager-check.json'),JSON.stringify(evidence,null,2));
  writeJson({...evidence,results:{checks:results.length,widths:[320,375,768,1440],textScales:[1,2],overflow:results.filter(r=>r.overflow).length,longValueOverflow:results.filter(r=>r.longValueOverflow).length},artifacts:'.local/evidence/'});
  if(!ok)process.exitCode=1;
 }finally{
  await browser?.close();
  if(dirname(root)!==parent||!root.startsWith(join(parent,'wb-fluid-check-')))throw new Error('unsafe_temporary_cleanup');
  rmSync(root,{recursive:true,force:true,maxRetries:5,retryDelay:100});
 }
}
if(import.meta.main)void main().catch(error=>{writeJson({status:'failed',code:errorCode(error)});process.exitCode=1;});
