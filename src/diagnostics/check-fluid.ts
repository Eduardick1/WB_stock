import { chromium } from 'playwright-core';
import { copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { resolve, dirname, join } from 'node:path';
import { tmpdir } from 'node:os';
import pino from 'pino';
import { createApplication } from '../bootstrap.js';
import { ROOT, loadSettings } from '../infrastructure/config.js';
import { errorCode } from '../domain/model.js';
import { writeJson } from '../infrastructure/safety.js';
import { CsvSource } from '../infrastructure/csv-source.js';

async function main(): Promise<void> {
  const parent=resolve(tmpdir());const temporary=mkdtempSync(join(parent,'wb-fluid-check-'));
  const artifacts=resolve(ROOT,'.local/evidence');mkdirSync(artifacts,{recursive:true});
  copyFileSync(resolve(ROOT,'tests/fixtures/source/stocks.csv'),resolve(temporary,'stocks.csv'));
  const audit = await new CsvSource().read(resolve(temporary,'stocks.csv'),new AbortController().signal);
  // Synthetic producer metadata only; the canonical fixture has no real formation time.
  writeFileSync(resolve(temporary,'stocks.csv.ready.json'), JSON.stringify({ schemaVersion:1,kind:'full',version:1,generatedAt:new Date().toISOString(),sha256:audit.hash,bytes:audit.bytes,rows:audit.rows }));
  const settings=loadSettings({root:temporary,environ:{STOCKS_CSV_PATH:'stocks.csv',STATE_DB_PATH:'state.sqlite3',WB_WAREHOUSE_ID:'1',WB_READS_ENABLED:'false',HTTP_HOST:'127.0.0.1',HTTP_PORT:'0'}});
  const app=createApplication(settings,{logger:pino({enabled:false})});
  let browser: Awaited<ReturnType<typeof chromium.launch>> | undefined;
  try {
    const run=await app.run('normal','cli');
    // A clearly synthetic stress case for wrapping, not a new warehouse observation.
    const issues=app.state.listIssues(run.id,100);issues.push({code:'synthetic_layout_stress_'+'long_message_'.repeat(24),barcode:'9'.repeat(64)});
    app.state.db.prepare('INSERT INTO run_issues VALUES (?,?,?)').run(run.id,issues.length+100,JSON.stringify(issues.at(-1)));
    const address=await app.listen(false);
    try { browser=await chromium.launch({channel:'msedge',headless:true}); }
    catch { browser=await chromium.launch({channel:'chrome',headless:true}); }
    const page=await browser.newPage();const errors:string[]=[];
    page.on('pageerror',()=>errors.push('page_error'));
    const results:{width:number;zoom:number;overflow:boolean}[]=[];
    for(const width of [320,375,768,1280,1920]) {
      await page.setViewportSize({width,height:900});await page.goto(address);
      const overflow=await page.evaluate(()=>document.documentElement.scrollWidth>window.innerWidth+1);
      results.push({width,zoom:1,overflow});
      if(width===320||width===1920)await page.screenshot({path:resolve(artifacts,`fluid-${width}.png`),fullPage:true});
    }
    await page.setViewportSize({width:1280,height:900});await page.goto(address);
    await page.evaluate(()=>{document.body.style.zoom='2';});
    results.push({width:1280,zoom:2,overflow:await page.evaluate(()=>document.documentElement.scrollWidth>window.innerWidth+1)});
    await page.screenshot({path:resolve(artifacts,'fluid-css-zoom-200.png'),fullPage:true});
    await page.keyboard.press('Tab');const focused=await page.evaluate(()=>document.activeElement!==document.body);
    const ok=results.every(r=>!r.overflow)&&focused&&errors.length===0;
    writeJson({status:ok?'ok':'failed',evidence:'real_headless_browser_synthetic_layout_stress',results,keyboardFocus:focused,pageErrors:errors.length,systemBrowserZoom:'not_tested',artifacts:'.local/evidence/'});
    if(!ok)process.exitCode=1;
  } finally {
    await browser?.close();await app.close();
    if(dirname(resolve(temporary))!==parent||!temporary.startsWith(join(parent,'wb-fluid-check-')))throw new Error('unsafe_temporary_cleanup');
    rmSync(temporary,{recursive:true,force:true,maxRetries:5,retryDelay:100});
  }
}
if(import.meta.main)void main().catch(error=>{writeJson({status:'failed',code:errorCode(error)});process.exitCode=1;});
