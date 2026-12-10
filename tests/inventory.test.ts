import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { CsvSource } from '../src/infrastructure/csv-source.js';
import { classifyQuantity } from '../src/domain/inventory.js';
import { buildPlan } from '../src/domain/plan.js';
import { ROOT } from '../src/infrastructure/config.js';
import { temporary, csv, catalog } from './helpers.js';

const source = new CsvSource(); const signal = () => new AbortController().signal;
test('real CSV: baseline counts, five invalid quantities and three duplicate groups',async()=>{
  const report=await source.read(resolve(ROOT,'tests/fixtures/source/stocks.csv'),signal());
  assert.equal(report.rows,3038);assert.equal(report.uniqueBarcodes,3035);
  assert.deepEqual(report.quantities,{positive:2799,zero:234,negative:2,fractional:1,non_numeric:1,empty:1,out_of_range:0});
  assert.equal(report.entries.length,3029);assert.equal(report.entries.filter(e=>e.amount===0).length,232);
  assert.equal(report.duplicates.filter(d=>!d.conflict).length,2);
  assert.equal(report.duplicates.length,3);assert.equal(report.duplicates.filter(d=>d.conflict).length,1);
  const conflict=report.duplicates.find(d=>d.conflict);assert.deepEqual(conflict?.lines,[1415,2675]);assert.deepEqual(conflict?.amounts,[254,214]);
  assert.deepEqual(report.issues.filter(i=>i.code.startsWith('quantity_')).map(i=>i.line),[314,377,1065,1410,2471]);
  assert.equal(report.hash,'f85bda9c559490fe3732b55eddc9bca56c60a7371988e18595a14abee5b4411b');
});
test('string identifiers preserve leading zeros; equivalent duplicate amounts are not added',async()=>temporary(async root=>{
  const report=await source.read(csv(root,'баркод;остаток\n00001;01\n1;2\n00001;1\n'),signal());
  assert.equal(report.uniqueBarcodes,2);assert.equal(report.issues.length,0);assert.equal(report.entries.find(e=>e.barcode==='00001')?.amount,1);
}));
test('negative, fractional, empty and unknown quantities are quarantined',async()=>temporary(async root=>{
  const report=await source.read(csv(root,'баркод;остаток\n01;-1\n02;12,5\n03;\n04;unknown\n'),signal());assert.equal(report.entries.length,0);assert.equal(report.issues.length,4);
}));
test('malformed rows never generate inferred zero targets',async()=>temporary(async root=>{
  const report=await source.read(csv(root,'баркод;остаток\n00001;5;unexpected\n02;0\n'),signal());
  assert.equal(report.issues[0]?.code,'field_count');assert.equal(buildPlan(report,catalog,1,[]).targets.length,0);
}));
test('invalid header never echoes file contents',async()=>temporary(async root=>{
  await assert.rejects(source.read(csv(root,'PRIVATE_CANARY'),signal()),error=>error instanceof Error && error.message==='invalid_csv_header');
}));
test('invalid quantity values do not appear in public diagnostics',async()=>temporary(async root=>{
  const report=await source.read(csv(root,'баркод;остаток\n01;PRIVATE_CANARY\n'),signal());assert.ok(!JSON.stringify(report.issues).includes('PRIVATE_CANARY'));
}));
test('invalid UTF8 gives a fixed code',async()=>temporary(async root=>{
  const path=csv(root);writeFileSync(path,Buffer.from([0xff,0xfe]));await assert.rejects(source.read(path,signal()),/csv_unreadable_or_malformed/);
}));
test('100000 rows can be read and analysed',async()=>temporary(async root=>{
  const rows=Array.from({length:100000},(_,i)=>`${String(i).padStart(13,'0')};${i%3}`).join('\n');
  const report=await source.read(csv(root,'баркод;остаток\n'+rows+'\n'),signal());assert.equal(report.rows,100000);assert.equal(report.uniqueBarcodes,100000);assert.equal(report.issues.length,0);
}));
test('unsafe integer quantities are rejected without rounding',()=>{assert.equal(classifyQuantity('9007199254740993').kind,'out_of_range');});
test('aliases with different amounts quarantine the entire size',async()=>temporary(async root=>{
  const report=await source.read(csv(root,'баркод;остаток\n00001;3\n00002;4\n'),signal());
  const plan=buildPlan(report,{...catalog,sizes:[{chrtId:101,barcodes:['00001','00002']}]},1,[]);
  assert.equal(plan.targets.length,0);assert.equal(plan.issues[0]?.code,'size_alias_conflict');
}));
test('equal aliases form one target, a missing observation remains unknown',async()=>temporary(async root=>{
  const report=await source.read(csv(root,'баркод;остаток\n00001;3\n00002;3\n'),signal());
  const plan=buildPlan(report,{...catalog,sizes:[{chrtId:101,barcodes:['00001','00002']}]},1,[]);
  assert.deepEqual(plan.targets,[{warehouseId:1,chrtId:101,amount:3,current:null,origins:[{barcode:'00001',line:2},{barcode:'00002',line:3}]}]);
}));
test('an invalid alias quarantines the size even when another alias is valid',async()=>temporary(async root=>{
  const report=await source.read(csv(root,'баркод;остаток\n00001;3\n00002;unknown\n'),signal());
  const plan=buildPlan(report,{...catalog,sizes:[{chrtId:101,barcodes:['00001','00002']}]},1,[]);
  assert.equal(plan.targets.length,0);assert.ok(plan.issues.some(i=>i.code==='size_has_quarantined_alias'));
}));
test('missing catalog and warehouse produce explicit incomplete reasons',async()=>temporary(async root=>{
  const report=await source.read(csv(root),signal());assert.deepEqual(buildPlan(report,null,null,[]).reasons,['catalog_unavailable','warehouse_not_configured']);
}));
test('aborted read is explicit and canonical fixture is unchanged',async()=>{
  const path=resolve(ROOT,'tests/fixtures/source/stocks.csv');const before=readFileSync(path);const controller=new AbortController();controller.abort();
  await assert.rejects(source.read(path,controller.signal),/interrupted/);assert.deepEqual(readFileSync(path),before);
});
