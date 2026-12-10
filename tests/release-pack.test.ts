import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdirSync,copyFileSync,writeFileSync,readFileSync} from 'node:fs';
import {resolve} from 'node:path';
import {execFileSync} from 'node:child_process';
import {createHash} from 'node:crypto';
import {temporary} from './helpers.js';
import {ROOT} from '../src/infrastructure/config.js';

test('release ZIP preserves commits and refs outside the HEAD history',{skip:process.platform!=='win32'},async()=>temporary(async root=>{
  const git=(args:string[])=>execFileSync('git',args,{cwd:root,windowsHide:true,encoding:'utf8',stdio:['ignore','pipe','pipe']}).trim();
  mkdirSync(resolve(root,'scripts'));mkdirSync(resolve(root,'docs/source'),{recursive:true});
  for(const file of ['build-rc.ps1','audit-repository.mjs'])copyFileSync(resolve(ROOT,'scripts',file),resolve(root,'scripts',file));
  const bytes=Buffer.from('synthetic source\r\n');writeFileSync(resolve(root,'docs/source/brief.md'),bytes);writeFileSync(resolve(root,'docs/source/manifest.json'),JSON.stringify({files:[{path:'docs/source/brief.md',sha256:createHash('sha256').update(bytes).digest('hex')}]}));writeFileSync(resolve(root,'.gitattributes'),'docs/source/brief.md -text\n');writeFileSync(resolve(root,'.gitignore'),'/out/\n');
  for(const args of [['init','--quiet'],['config','user.name','Synthetic Test'],['config','user.email','synthetic@example.invalid'],['add','.'],['commit','--quiet','-m','base']])git(args);
  const base=git(['rev-parse','HEAD']);writeFileSync(resolve(root,'extra.txt'),'synthetic extra history');git(['add','.']);git(['commit','--quiet','-m','extra']);git(['update-ref','refs/diagnostics/synthetic','HEAD']);git(['reset','--hard','--quiet',base]);
  const output=execFileSync('powershell',['-NoProfile','-NonInteractive','-ExecutionPolicy','Bypass','-File',resolve(root,'scripts/build-rc.ps1'),'-Destination',resolve(root,'out')],{cwd:root,windowsHide:true,encoding:'utf8',stdio:['ignore','pipe','pipe']});assert.ok(output.includes('RC_ZIP'));
  const clone=resolve(root,'out/wb-stock-sync');const copied=(args:string[])=>execFileSync('git',args,{cwd:clone,windowsHide:true,encoding:'utf8',stdio:['ignore','pipe','pipe']}).trim();
  assert.equal(copied(['rev-parse','HEAD']),base);assert.equal(copied(['rev-list','--all']),git(['rev-list','--all']));assert.equal(copied(['for-each-ref','--format=%(refname) %(objectname)']),git(['for-each-ref','--format=%(refname) %(objectname)']));assert.equal(copied(['status','--porcelain']),'');assert.ok(readFileSync(resolve(clone,'docs/source/brief.md')).equals(bytes));
}));
