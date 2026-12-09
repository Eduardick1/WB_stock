import { test } from 'node:test';
import assert from 'node:assert/strict';
import { appendFileSync, copyFileSync, mkdirSync, readFileSync, rmSync, truncateSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { setImmediate as yieldLoop } from 'node:timers/promises';
import pino from 'pino';
import { CsvSource } from '../src/infrastructure/csv-source.js';
import { ImportFailure } from '../src/domain/model.js';
import { classifyQuantity } from '../src/domain/inventory.js';
import { createApplication } from '../src/bootstrap.js';
import { SqliteStore } from '../src/infrastructure/sqlite/store.js';
import { MIGRATIONS } from '../src/infrastructure/sqlite/migrate.js';
import { ROOT } from '../src/infrastructure/config.js';
import { temporary, csv, ready, settings, catalog, running } from './helpers.js';
import { wbHarness } from './wb-helper.js';

const signal = () => new AbortController().signal;
const logger = () => pino({ enabled: false });
const read = (path: string, source = new CsvSource()) => source.read(path, signal(), `${path}.ready.json`);

test('independent fixture oracle uses raw CRLF records, not the production classifier', () => {
  const raw = readFileSync(resolve(ROOT, 'tests/fixtures/source/stocks.csv'), 'utf8');
  assert.ok(!raw.includes('"')); assert.ok(raw.endsWith('\r\n'));
  const lines = raw.split('\r\n'); assert.equal(lines.shift(), 'баркод;остаток'); lines.pop();
  const groups = new Map<string, string[]>(); const invalid: number[] = [];
  lines.forEach((line, n) => {
    const fields = line.split(';'); assert.equal(fields.length, 2);
    const barcode = fields[0]!; const amount = fields[1]!;
    const group = groups.get(barcode) ?? []; group.push(amount); groups.set(barcode, group);
    if (!/^\d+$/.test(amount)) invalid.push(n + 2);
  });
  const duplicates = [...groups.values()].filter(values => values.length > 1);
  const usable = [...groups.values()].filter(values => values.every(value => /^\d+$/.test(value)) && new Set(values).size === 1);
  assert.equal(lines.length, 3038); assert.equal(groups.size, 3035);
  assert.deepEqual(invalid, [314, 377, 1065, 1410, 2471]);
  assert.equal(duplicates.filter(values => new Set(values).size === 1).length, 2);
  assert.deepEqual(duplicates.filter(values => new Set(values).size > 1), [['254', '214']]);
  assert.equal(usable.length, 3029); assert.equal(usable.filter(values => BigInt(values[0]!) === 0n).length, 232);
});

test('BOM, CRLF and split multibyte UTF8 preserve string barcodes and physical starting lines', async () => temporary(async root => {
  const path = csv(root, '\uFEFFбаркод;остаток\r\n00001;0\r\n00002;"bad\r\nvalue"\r\n00003;\r\n');
  const snapshot = await read(path, new CsvSource(() => new Date('2026-12-10T00:00:00.000Z'), { highWaterMark: 1 }));
  assert.deepEqual(snapshot.entries, [{ barcode: '00001', amount: 0, lines: [2] }]);
  assert.deepEqual(snapshot.issues.map(i => [i.code, i.line]), [['quantity_non_numeric', 3], ['quantity_empty', 5]]);
  assert.ok(snapshot.issues.every(i => i.message && !i.message.includes('bad')));
  assert.equal(snapshot.manifest?.generatedAt, '2026-12-09T00:00:00.000Z');
  assert.equal(snapshot.observedAt, '2026-12-10T00:00:00.000Z');
}));

test('real fixture publishes only its 3029 candidates and persists all rejected physical lines', async () => temporary(async root => {
  const path = resolve(root,'input.csv'); copyFileSync(resolve(ROOT,'tests/fixtures/source/stocks.csv'),path); ready(path);
  const app = createApplication(settings(root),{logger:logger()});
  try {
    const run = await app.run('normal','cli'); assert.equal(run.source?.outcome,'published');
    assert.deepEqual(app.state.db.prepare('SELECT count(*) AS n FROM import_entries').get(),{n:3029});
    assert.deepEqual(app.state.db.prepare('SELECT count(*) AS n FROM import_entries WHERE amount=0').get(),{n:232});
    assert.deepEqual(app.state.listIssues(run.id,100).map(i=>i.line).sort((a,b)=>a!-b!),[314,377,1065,1410,1415,2471,2675]);
    assert.ok(app.state.listIssues(run.id,100).every(i=>i.message));
  } finally { await app.close(); }
}));

test('quantity grammar validates lexical form and range before conversion', () => {
  for (const [raw, kind] of [['', 'empty'], [' ', 'empty'], ['-0', 'negative'], ['-1','negative'], ['1.0','fractional'], ['.5','fractional'], ['1,','fractional'], ['text','non_numeric'], ['1e3','non_numeric'], ['0x10','non_numeric'], ['Infinity','non_numeric'], ['9007199254740992','out_of_range']]) {
    assert.equal(classifyQuantity(raw!).kind, kind, raw);
    assert.equal(classifyQuantity(raw!).amount, null);
  }
  assert.equal(classifyQuantity(' +00012 ').amount, 12);
  assert.equal(classifyQuantity('0009007199254740991').amount, Number.MAX_SAFE_INTEGER);
});

test('malformed duplicate quarantines all occurrences; exact duplicates keep all source lines', async () => temporary(async root => {
  const snapshot = await read(csv(root, 'баркод;остаток\n00001;12\n00001;12;extra\n00002;01\n00002;+1\n00003;0\n'));
  assert.deepEqual(snapshot.entries, [{ barcode: '00002', amount: 1, lines: [4,5] }, { barcode: '00003', amount: 0, lines: [6] }]);
  assert.ok(snapshot.issues.some(i => i.line === 2 && i.code === 'duplicate_conflict'));
  assert.ok(snapshot.issues.some(i => i.line === 3 && i.code === 'field_count'));
}));

test('missing manifest blocks publication but standalone audit remains available', async () => temporary(async root => {
  const path = csv(root); rmSync(`${path}.ready.json`);
  assert.equal((await new CsvSource().read(path, signal())).entries.length, 1);
  const app = createApplication(settings(root), { logger: logger() });
  try { const run = await app.run('normal','cli'); assert.equal(run.status,'blocked'); assert.ok(run.reasons.includes('source_not_ready')); assert.equal(app.state.loadPublishedSource(), null); }
  finally { await app.close(); }
}));

test('header-only and fully quarantined snapshots never publish', async () => temporary(async root => {
  const app = createApplication(settings(root), { logger: logger() });
  try {
    csv(root); await app.run('normal','cli'); const before = app.state.loadPublishedSource();
    csv(root,'баркод;остаток\r\n'); ready(resolve(root,'input.csv'),{version:2});
    const empty = await app.run('normal','cli'); assert.ok(empty.reasons.includes('source_empty'));
    csv(root,'баркод;остаток\n00001;\n'); ready(resolve(root,'input.csv'),{version:3});
    const bad = await app.run('normal','cli'); assert.ok(bad.reasons.includes('source_no_candidates'));
    assert.ok(app.state.listIssues(bad.id,100).some(i => i.line === 2 && i.code === 'quantity_empty' && i.message));
    assert.deepEqual(app.state.loadPublishedSource(), before);
  } finally { await app.close(); }
}));

test('syntactically valid truncated last record is rejected by byte/hash integrity', async () => temporary(async root => {
  const path = csv(root, 'баркод;остаток\r\n00001;12\r\n00002;209\r\n');
  truncateSync(path, readFileSync(path).length - 3);
  await assert.rejects(read(path), /source_integrity_mismatch/);
  assert.equal((await new CsvSource().read(path, signal())).entries[1]?.amount, 20);
}));

test('a complete final record without newline is accepted when its manifest matches', async () => temporary(async root => {
  assert.equal((await read(csv(root, 'баркод;остаток\r\n00001;12'))).entries[0]?.amount, 12);
}));

test('unterminated quoted record and invalid UTF8 preserve fixed diagnostics without raw values', async () => temporary(async root => {
  for (const body of [Buffer.from('баркод;остаток\n00001;"PRIVATE_CANARY'), Buffer.from([0xff,0xfe])]) {
    const path = csv(root); writeFileSync(path,body); ready(path);
    await assert.rejects(read(path), error => error instanceof ImportFailure && error.code === 'csv_unreadable_or_malformed'
      && !!error.audit?.issues.some(i => i.line && i.message) && !JSON.stringify(error.audit?.issues).includes('PRIVATE_CANARY'));
  }
}));

test('producer appending during streaming defers import deterministically', async () => temporary(async root => {
  const path = csv(root); let changed = false;
  const source = new CsvSource(undefined, { highWaterMark: 1, afterChunk: async () => {
    if (!changed) { changed = true; appendFileSync(path, '00002;4\n'); }
  } });
  await assert.rejects(read(path, source), /source_changed_during_read/);
}));

test('manifest replacement during reading defers publication', async () => temporary(async root => {
  const path = csv(root); let changed = false;
  const source = new CsvSource(undefined, { highWaterMark: 1, afterChunk: async () => {
    if (!changed) { changed = true; ready(path,{version:2}); }
  } });
  await assert.rejects(read(path, source), /source_not_ready/);
}));

test('manifest schema, UTC, counts and delta mode fail with explicit safe codes', async () => temporary(async root => {
  const path = csv(root); const good = ready(path);
  for (const [change, code] of [
    [{ kind: 'delta' }, 'source_kind_unsupported'], [{ version: 0 }, 'source_manifest_invalid'],
    [{ generatedAt: '2026-12-09T04:00:00+04:00' }, 'source_manifest_invalid'],
    [{ generatedAt: '2026-02-30T00:00:00.000Z' }, 'source_manifest_invalid'],
    [{ rows: 2 }, 'source_integrity_mismatch'], [{ bytes: good.bytes + 1 }, 'source_integrity_mismatch'],
  ] as const) {
    writeFileSync(`${path}.ready.json`,JSON.stringify({ ...good, ...change }));
    await assert.rejects(read(path),new RegExp(code));
  }
  writeFileSync(`${path}.ready.json`, 'PRIVATE_CANARY');
  await assert.rejects(read(path), /source_manifest_invalid/);
  writeFileSync(`${path}.ready.json`, ' '.repeat(16385));
  await assert.rejects(read(path), /source_manifest_invalid/);
}));

test('partial import persists candidates and all rejected lines before a downstream WB failure', async () => temporary(async root => {
  csv(root,'баркод;остаток\n00001;3\n00002;\n00003;1.5\n00004;text\n00005;254\n00005;214\n');
  const h=await wbHarness(root);
  for(let i=0;i<5;i++)h.simulator.enqueue({method:'GET',path:'/api/v3/warehouses',drop:true});
  const app = createApplication(settings(root), { logger: logger(), wb:h.reader });
  try {
    const run = await app.run('normal','cli'); assert.equal(run.status,'failed'); assert.equal(run.source?.outcome,'published');
    assert.deepEqual(app.state.db.prepare('SELECT barcode,amount,source_lines FROM import_entries').all(), [{barcode:'00001',amount:3,source_lines:'[2]'}]);
    const issues = app.state.listIssues(run.id,100);
    for (const line of [3,4,5,6,7]) assert.ok(issues.some(i => i.line === line && i.message));
    assert.equal(app.state.loadPublishedSource()?.runId,run.id);
    const response = await app.server.inject({method:'GET',url:'/api/status'});
    const status = response.json<{canWriteWb:boolean;publishedSource:{runId:string};runs:{source:{outcome:string}}[]}>();
    assert.equal(status.canWriteWb,false); assert.equal(status.publishedSource.runId,run.id); assert.equal(status.runs[0]?.source.outcome,'published');
    const html = await app.server.inject({method:'GET',url:'/'});
    assert.ok(html.body.includes('Количество не указано.')); assert.ok(html.body.includes('строка 3')); assert.ok(html.body.includes('Сформировано источником'));
  } finally { await app.close();await h.close(); }
}));

test('same version is idempotent; a new version with identical content is a new heartbeat', async () => temporary(async root => {
  const path = csv(root); let now = new Date('2026-12-10T00:00:00.000Z');
  const app = createApplication(settings(root), { logger: logger(), now: () => now });
  try {
    const first = await app.run('normal','cli'); const original = app.state.loadPublishedSource();
    now = new Date('2026-12-10T00:01:00.000Z');
    const repeated = await app.run('normal','timer'); assert.equal(repeated.source?.outcome,'unchanged');
    assert.deepEqual(app.state.loadPublishedSource(),original);
    assert.equal(repeated.source?.manifest?.generatedAt, original?.manifest?.generatedAt);
    assert.notEqual(repeated.source?.observedAt,original?.observedAt);
    assert.deepEqual(app.state.db.prepare('SELECT count(*) AS n FROM import_entries').get(),{n:1});
    ready(path,{version:2,generatedAt:'2026-12-10T00:00:30.000Z'});
    const next = await app.run('normal','timer'); assert.equal(next.source?.outcome,'published');
    assert.equal(next.sourceHash,first.sourceHash); assert.equal(app.state.loadPublishedSource()?.manifest?.version,2);
    assert.equal(app.state.loadPublishedSource()?.manifest?.generatedAt,'2026-12-10T00:00:30.000Z');
    assert.equal(app.state.loadPublishedSource()?.entriesImportId,first.id);
    assert.deepEqual(app.state.db.prepare('SELECT count(*) AS n FROM import_entries').get(),{n:1});
  } finally { await app.close(); }
}));

test('reused version with different content or timestamp and older versions never replace active source', async () => temporary(async root => {
  const path = csv(root); const app = createApplication(settings(root), { logger: logger() });
  try {
    await app.run('normal','cli'); const first = app.state.loadPublishedSource();
    ready(path,{generatedAt:'2026-12-10T00:00:00.000Z'});
    assert.ok((await app.run('normal','cli')).reasons.includes('source_version_conflict'));
    csv(root,'баркод;остаток\n00001;4\n');
    assert.ok((await app.run('normal','cli')).reasons.includes('source_version_conflict'));
    assert.deepEqual(app.state.loadPublishedSource(),first);
    ready(path,{version:2}); await app.run('normal','cli'); const second = app.state.loadPublishedSource();
    ready(path,{version:1}); assert.ok((await app.run('normal','cli')).reasons.includes('source_version_regression'));
    assert.deepEqual(app.state.loadPublishedSource(),second);
  } finally { await app.close(); }
}));

test('dry-run stores candidates but does not publish or reserve a version', async () => temporary(async root => {
  csv(root); const app = createApplication(settings(root), { logger: logger() });
  try {
    await app.state.saveCatalog(catalog,signal()); const preview = await app.run('dry-run','cli');
    assert.equal(preview.status,'preview'); assert.equal(preview.source?.outcome,'preview'); assert.equal(app.state.loadPublishedSource(),null);
    assert.deepEqual(app.state.db.prepare('SELECT count(*) AS n FROM source_versions').get(),{n:0});
    assert.equal((await app.run('normal','cli')).source?.outcome,'published');
    const published = app.state.loadPublishedSource(); ready(resolve(root,'input.csv'),{version:2});
    assert.equal((await app.run('dry-run','cli')).source?.outcome,'preview');
    assert.deepEqual(app.state.loadPublishedSource(),published);
    assert.equal((await app.run('normal','cli')).source?.outcome,'published');
  } finally { await app.close(); }
}));

test('missing rows and quarantined aliases generate no zeros and retain mapping line numbers', async () => temporary(async root => {
  csv(root,'баркод;остаток\n00001;3\n00002;4\n00003;0\n');
  const app = createApplication(settings(root), { logger: logger() });
  try {
    await app.state.saveCatalog({ ...catalog, sizes: [{chrtId:101,barcodes:['00001','00002']},{chrtId:102,barcodes:['absent']}] },signal());
    const run = await app.run('dry-run','cli'); assert.equal(run.counts.plannedPairs,0);
    const issues = app.state.listIssues(run.id,100);
    for (const line of [2,3,4]) assert.ok(issues.some(i => i.line === line && i.message));
  } finally { await app.close(); }
}));

test('failed publication rolls back version acceptance and preserves previous generation', async () => temporary(async root => {
  const path = csv(root); const app = createApplication(settings(root), { logger: logger() });
  try {
    await app.run('normal','cli'); const previous = app.state.loadPublishedSource();
    app.state.db.exec("CREATE TRIGGER fail_publication BEFORE INSERT ON active_source BEGIN SELECT RAISE(ABORT,'synthetic publication failure'); END;");
    ready(path,{version:2}); const failed = await app.run('normal','cli'); assert.equal(failed.status,'failed');
    assert.deepEqual(app.state.loadPublishedSource(),previous);
    assert.deepEqual(app.state.db.prepare('SELECT count(*) AS n FROM source_versions').get(),{n:1});
    assert.deepEqual(app.state.db.prepare('SELECT count(*) AS n FROM import_entries WHERE import_id=?').get(failed.id),{n:0});
    app.state.db.exec('DROP TRIGGER fail_publication'); assert.equal((await app.run('normal','cli')).source?.outcome,'published');
  } finally { await app.close(); }
}));

test('cancelled staging and restart recovery preserve the active source and diagnose interruption', async () => temporary(async root => {
  const path = csv(root); const dbPath = resolve(root,'state.sqlite3'); let state = new SqliteStore(dbPath);
  try {
    state.createRun(running('first')); state.beginImport('first'); await state.saveImport('first',await read(path),'normal',signal());
    const previous = state.loadPublishedSource();
    csv(root,'баркод;остаток\n'+Array.from({length:1000},(_,i)=>`${String(i).padStart(6,'0')};1`).join('\n')+'\n'); ready(path,{version:2});
    const snapshot = await read(path); const controller = new AbortController();
    state.createRun(running('cancelled')); state.beginImport('cancelled');
    const pending = state.saveImport('cancelled',snapshot,'normal',controller.signal);
    await yieldLoop();
    assert.deepEqual(state.db.prepare("SELECT count(*) AS n FROM import_entries WHERE import_id='cancelled'").get(),{n:500});
    assert.deepEqual(state.loadPublishedSource(),previous);
    controller.abort(); await assert.rejects(pending,/interrupted/);
    await state.rejectImport('cancelled','interrupted',snapshot,snapshot);
    assert.deepEqual(state.loadPublishedSource(),previous);
    state.createRun(running('crashed')); state.beginImport('crashed');
    state.db.prepare("UPDATE source_imports SET outcome='staging' WHERE run_id='crashed'").run();
    state.db.prepare("INSERT INTO import_entries VALUES ('crashed','00099',5,'[2]')").run();
    state.close(); state = new SqliteStore(dbPath); state.recoverInterrupted('2026-12-10T00:00:00.000Z');
    assert.deepEqual(state.loadPublishedSource(),previous);
    assert.deepEqual(state.db.prepare("SELECT outcome FROM source_imports WHERE run_id='crashed'").get(),{outcome:'interrupted'});
    assert.deepEqual(state.db.prepare("SELECT count(*) AS n FROM import_entries WHERE import_id='crashed'").get(),{n:0});
    assert.equal(state.listRuns(20).find(r=>r.id==='crashed')?.status,'interrupted');
  } finally { state.close(); }
}));

test('100000 streamed candidates publish with provenance in bounded SQLite batches', async () => temporary(async root => {
  csv(root,'баркод;остаток\n'+Array.from({length:100000},(_,i)=>`${String(i).padStart(13,'0')};${i%3}`).join('\n')+'\n');
  const app = createApplication(settings(root),{logger:logger()});
  try {
    const run = await app.run('normal','cli'); assert.equal(run.source?.outcome,'published');
    assert.deepEqual(app.state.db.prepare('SELECT count(*) AS n FROM import_entries').get(),{n:100000});
    assert.deepEqual(app.state.db.prepare("SELECT amount,source_lines FROM import_entries WHERE barcode='0000000099999'").get(),{amount:0,source_lines:'[100001]'});
    assert.equal(app.state.loadPublishedSource()?.runId,run.id);
  } finally { await app.close(); }
}));

test('migration from hash-only history does not manufacture a published source', async () => temporary(async root => {
  const directory = resolve(root,'migrations'); mkdirSync(directory);
  copyFileSync(resolve(MIGRATIONS,'001_initial.sql'),resolve(directory,'001_initial.sql'));
  const path = resolve(root,'state.sqlite3'); let state = new SqliteStore(path,directory);
  state.createRun(running('legacy')); state.db.prepare('INSERT INTO snapshots VALUES (?,?,?,?,?)').run('old-hash',10,1,'2026-12-09','2026-12-09'); state.close();
  copyFileSync(resolve(MIGRATIONS,'002_source_imports.sql'),resolve(directory,'002_source_imports.sql'));
  state = new SqliteStore(path,directory);
  try { assert.equal(state.listRuns(10).length,1); assert.equal(state.loadPublishedSource(),null); assert.deepEqual(state.db.prepare('SELECT count(*) AS n FROM snapshots').get(),{n:1}); }
  finally { state.close(); }
}));
