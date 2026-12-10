import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, writeFileSync, readFileSync, readdirSync } from 'node:fs';
import { resolve } from 'node:path';
import { createHash } from 'node:crypto';
import { checkSources,checkSourceFilters,checkSourceBlobs,checkGitPatterns,command } from '../src/diagnostics/check-project.js';
import { ROOT } from '../src/infrastructure/config.js';
import { escapeHtml } from '../src/delivery/html.js';
import { temporary } from './helpers.js';

test('canonical sources and their Git filters preserve original bytes',()=>{assert.ok(checkSources());assert.ok(checkSourceFilters());assert.ok(checkSourceBlobs());});
test('Git blob guard catches a normalized HEAD even after the correct source has been staged',async()=>temporary(async root=>{
  const dir=resolve(root,'docs/source');mkdirSync(dir,{recursive:true});const path=resolve(dir,'fixture.csv');const canonical=Buffer.from('header\r\nvalue\r\n');
  writeFileSync(resolve(dir,'manifest.json'),JSON.stringify({files:[{path:'docs/source/fixture.csv',sha256:createHash('sha256').update(canonical).digest('hex')}]}));
  writeFileSync(resolve(root,'.gitattributes'),'docs/source/fixture.csv -text\n');writeFileSync(path,'header\nvalue\n');
  for(const args of [['init','--quiet'],['config','user.name','Synthetic Test'],['config','user.email','synthetic@example.invalid'],['add','.'],['commit','--quiet','-m','synthetic fixture']])assert.equal(command('git',args,root).code,0);
  writeFileSync(path,canonical);assert.equal(checkSources(root),true);assert.equal(checkSourceFilters(root),true);assert.equal(checkSourceBlobs(root),false);
  assert.equal(command('git',['add','--renormalize','.'],root).code,0);assert.equal(checkSourceBlobs(root),false);
  assert.equal(command('git',['commit','--quiet','-m','preserve original bytes'],root).code,0);assert.equal(checkSourceBlobs(root),true);
}));
test('Git canaries exclude private paths while keeping public sources',()=>assert.ok(checkGitPatterns()));
test('source modification is detected without overwriting it',async()=>temporary(async root=>{
  mkdirSync(resolve(root,'docs/source'),{recursive:true});const path=resolve(root,'docs/source/brief.md');writeFileSync(path,'changed');writeFileSync(resolve(root,'docs/source/manifest.json'),JSON.stringify({files:[{path:'docs/source/brief.md',sha256:createHash('sha256').update('original').digest('hex')}]}));
  assert.equal(checkSources(root),false);assert.equal(readFileSync(path,'utf8'),'changed');
}));
test('binary source attribute prevents CRLF normalization',async()=>temporary(async root=>{
  command('git',['init','--quiet'],root);command('git',['config','core.autocrlf','true'],root);mkdirSync(resolve(root,'docs/source'),{recursive:true});writeFileSync(resolve(root,'docs/source/brief.md'),'original\r\nsource\r\n');writeFileSync(resolve(root,'docs/source/manifest.json'),JSON.stringify({files:[{path:'docs/source/brief.md',sha256:'unused'}]}));
  assert.equal(checkSourceFilters(root),false);writeFileSync(resolve(root,'.gitattributes'),'docs/source/brief.md -text\n');assert.equal(checkSourceFilters(root),true);
}));
test('inner layers have no framework, filesystem, database or transport imports',()=>{
  for(const layer of ['domain','application'])for(const file of readdirSync(resolve(ROOT,'src',layer))){const text=readFileSync(resolve(ROOT,'src',layer,file),'utf8');for(const match of text.matchAll(/from\s+['"]([^'"]+)['"]/g)){assert.ok(!/node:|fastify|sqlite|infrastructure|delivery|pino|csv-parse/.test(match[1]??''));}}
});
test('HTML escapes injected markup and masks credentials',()=>{assert.equal(escapeHtml('<script>"x"</script>'),'&lt;script&gt;&quot;x&quot;&lt;/script&gt;');assert.ok(escapeHtml('Bearer opaque-private').includes('[REDACTED]'));});
