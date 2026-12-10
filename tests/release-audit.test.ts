import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync,writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { temporary } from './helpers.js';
import { ROOT } from '../src/infrastructure/config.js';

function scan(root:string){const result=spawnSync(process.execPath,[resolve(ROOT,'scripts/audit-repository.mjs'),'--root',root],{encoding:'utf8',windowsHide:true});return {code:result.status,report:JSON.parse(result.stdout) as {findings:number;objects:number;allowedPrivateFiles:number}};}
function git(root:string,args:string[],input?:string){const result=spawnSync('git',args,{cwd:root,input,encoding:'utf8',windowsHide:true});assert.equal(result.status,0);}
test('release audit finds an unreachable credential object without printing its content',async()=>temporary(async root=>{
  git(root,['init','--quiet']);const canary=['eyJ','SYNTHETICHEADER','.','SYNTHETICPAYLOAD','.','SYNTHETICSIGNATURE'].join('');
  git(root,['hash-object','-w','--stdin'],canary);const result=scan(root);assert.equal(result.code,1);assert.ok(result.report.findings>0);assert.equal(result.report.objects,1);
}));
test('release audit distinguishes private storage from a public credential copy',async()=>temporary(async root=>{
  git(root,['init','--quiet']);const dir=resolve(root,'.local/secrets');mkdirSync(dir,{recursive:true});const canary=['eyJ','SYNTHETICHEADER','.','SYNTHETICPAYLOAD','.','SYNTHETICSIGNATURE'].join('');writeFileSync(resolve(dir,'wb-token.md'),canary);
  assert.equal(scan(root).code,0);writeFileSync(resolve(root,'public.txt'),canary);const result=scan(root);assert.equal(result.code,1);assert.equal(result.report.findings,1);
}));
