import { test } from 'node:test';
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { existsSync, writeFileSync } from 'node:fs';
import { loadSettings, readEnvFile } from '../src/infrastructure/config.js';
import { loadToken, redact } from '../src/infrastructure/safety.js';
import { temporary, syntheticToken } from './helpers.js';

test('write configuration requires explicit account, warehouse and read capability',async()=>temporary(async root=>{
  for(const extra of [{WB_WRITES_ENABLED:'perhaps'},{WB_WRITES_ENABLED:'true'},{WB_WRITES_ENABLED:'true',WB_READS_ENABLED:'true',WB_WAREHOUSE_ID:'1'},{WB_WRITES_ENABLED:'true',WB_READS_ENABLED:'true',WB_WAREHOUSE_ID:'1',WB_ACCOUNT_ID:'bad account'}])
    assert.throws(()=>loadSettings({root,environ:{STOCKS_CSV_PATH:'input.csv',...extra}}));
  assert.equal(loadSettings({root,environ:{STOCKS_CSV_PATH:'input.csv'}}).writesEnabled,false);
  const valid=loadSettings({root,environ:{STOCKS_CSV_PATH:'input.csv',WB_WRITES_ENABLED:'true',WB_READS_ENABLED:'true',WB_WAREHOUSE_ID:'1',WB_ACCOUNT_ID:'account-1'}});
  assert.equal(valid.writesEnabled,true);assert.equal(valid.sourceMaxAgeMs,3600000);assert.equal(existsSync(resolve(root,'.local')),false);
}));

test('no fixture fallback or guessed warehouse',async()=>temporary(async root=>{
  assert.throws(()=>loadSettings({root,environ:{}}),/stocks_csv_path_required/);
  assert.throws(()=>loadSettings({root,environ:{STOCKS_CSV_PATH:'tests/fixtures/source/stocks.csv'}}),/test_fixture_is_not_a_working_source/);
  assert.equal(loadSettings({root,environ:{},sourceRequired:false}).warehouseId,null);
}));
test('environment overrides literal env file',async()=>temporary(async root=>{
  const path=resolve(root,'.env');writeFileSync(path,'STOCKS_CSV_PATH="old.csv"\nWB_WAREHOUSE_ID=1\n');
  const config=loadSettings({root,envFile:path,environ:{STOCKS_CSV_PATH:'new.csv'}});assert.equal(config.csvPath,resolve(root,'new.csv'));assert.equal(config.warehouseId,1);
}));

test('manifest path follows the working source or an explicit safe setting',async()=>temporary(async root=>{
  const base={STOCKS_CSV_PATH:'input.csv'};
  assert.equal(loadSettings({root,environ:base}).manifestPath,resolve(root,'input.csv.ready.json'));
  assert.equal(loadSettings({root,environ:{...base,STOCKS_MANIFEST_PATH:'exchange/ready.json'}}).manifestPath,resolve(root,'exchange/ready.json'));
  for(const path of ['input.csv','.local/state/stocks.sqlite3','.local/secrets/wb-token.md','tests/fixtures/ready.json'])
    assert.throws(()=>loadSettings({root,environ:{...base,STOCKS_MANIFEST_PATH:path}}),/unsafe_state_or_source_path/);
}));
test('env never executes or expands shell syntax',async()=>temporary(async root=>{
  const path=resolve(root,'.env');writeFileSync(path,"STOCKS_CSV_PATH='$(not-a-command)/$HOME.csv'\n");assert.equal(readEnvFile(path)['STOCKS_CSV_PATH'],'$(not-a-command)/$HOME.csv');
}));
test('explicit offline settings never load a local env file',async()=>temporary(async root=>{
  writeFileSync(resolve(root,'.env'),'PRIVATE_CANARY');
  assert.equal(loadSettings({root,envFile:false,environ:{},sourceRequired:false}).readsEnabled,false);
}));
test('bad env contents are not echoed',async()=>temporary(async root=>{
  const path=resolve(root,'.env');writeFileSync(path,'PRIVATE_CANARY');assert.throws(()=>readEnvFile(path),/^AppError: invalid_env_assignment$/);
}));
test('production, foreign and credential URLs are refused',async()=>temporary(async root=>{
  for(const url of ['https://marketplace-api.wildberries.ru','https://example.com','http://marketplace-api.essentq.ru','https://secret@example.com','https://marketplace-api.essentq.ru/path','https://marketplace-api.essentq.ru?token=private'])
    assert.throws(()=>loadSettings({root,sourceRequired:false,environ:{WB_MARKETPLACE_BASE_URL:url}}),/api_address_outside_training_allowlist/);
}));
test('bad interval, warehouse, booleans and limits fail before creating a database',async()=>temporary(async root=>{
  for(const pair of [{SYNC_INTERVAL_SECONDS:'0'},{WB_WAREHOUSE_ID:'-1'},{WB_WAREHOUSE_ID:'1.5'},{WB_WAREHOUSE_ID:'0'},{WB_READS_ENABLED:'perhaps'},{WB_BATCH_SIZE:'1001'}])
    assert.throws(()=>loadSettings({root,environ:{STOCKS_CSV_PATH:'input.csv',...pair}}));
  assert.equal(existsSync(resolve(root,'.local')),false);
}));
test('online mode requires an explicit warehouse',async()=>temporary(async root=>{assert.throws(()=>loadSettings({root,sourceRequired:false,environ:{WB_READS_ENABLED:'true'}}),/warehouse_id_required/);}));
test('token stays in memory and its Markdown format is preserved',async()=>temporary(async root=>{
  const path=resolve(root,'private.md');const token=syntheticToken();writeFileSync(path,'# private\n'+token+'\n');assert.equal(loadToken(path),token);
  writeFileSync(path,'not a credential');assert.throws(()=>loadToken(path),/credential_file_must_contain_one_token/);
}));
test('redaction covers nested keys, embedded values and opaque Bearer strings',()=>{
  const token=syntheticToken();const result=JSON.stringify(redact({Authorization:token,nested:{password:'private'},message:'prefix '+token,other:'Bearer opaque-value'}));
  assert.ok(!result.includes(token));assert.ok(!result.includes('opaque-value'));assert.ok(!result.includes('"private"'));
});
