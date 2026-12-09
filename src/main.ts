#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { createApplication } from './bootstrap.js';
import { runExitCode } from './application/sync-once.js';
import { AppError, errorCode } from './domain/model.js';
import { loadSettings } from './infrastructure/config.js';
import { writeJson } from './infrastructure/safety.js';
import { acquireOwnership } from './infrastructure/sqlite/ownership.js';
import { SqliteStore } from './infrastructure/sqlite/store.js';

async function main(): Promise<void> {
  let args: ReturnType<typeof parseArgs>;
  try { args = parseArgs({ allowPositionals: true, options: { once: { type: 'boolean' }, 'dry-run': { type: 'boolean' }, online: { type: 'boolean' }, 'env-file': { type: 'string' } } }); }
  catch { throw new AppError('invalid_cli_arguments'); }
  const command = args.positionals[0] ?? 'serve';
  if (!['serve', 'sync', 'migrate'].includes(command) || args.positionals.length > 1) throw new AppError('invalid_cli_command');
  if (command === 'sync' && args.values['once'] !== true || command !== 'sync' && (args.values['once'] || args.values['dry-run'])) throw new AppError('flags_require_sync_once');
  const envFile = args.values['env-file'];
  const settings = loadSettings({ ...(typeof envFile === 'string' ? { envFile } : {}), online: args.values['online'] === true, sourceRequired: command !== 'migrate' });
  if (command === 'migrate') {
    const release = acquireOwnership(settings.dbPath);
    try { const state = new SqliteStore(settings.dbPath); state.close(); writeJson({ status: 'ok', operation: 'migrate' }); } finally { release(); }
    return;
  }
  const app = createApplication(settings); let signalCode = 0;
  const stop = (signal: 'SIGINT' | 'SIGTERM') => {
    signalCode = signal === 'SIGINT' ? 130 : 143;
    void app.close().then(() => { process.exitCode = command === 'serve' ? 0 : signalCode; }).catch(() => { process.exitCode = 1; });
  };
  const onInt = () => stop('SIGINT'); const onTerm = () => stop('SIGTERM');
  process.once('SIGINT', onInt); process.once('SIGTERM', onTerm);
  if (command === 'serve') {
    try { const address = await app.listen(); writeJson({ event: 'listening', address, canWriteWb: false }); }
    catch (error) { await app.close(); throw error; }
  } else {
    try { const run = await app.run(args.values['dry-run'] === true ? 'dry-run' : 'normal', 'cli'); writeJson(run); process.exitCode = signalCode || runExitCode(run); }
    finally { await app.close(); process.removeListener('SIGINT', onInt); process.removeListener('SIGTERM', onTerm); }
  }
}
main().catch(error => { writeJson({ status: 'error', code: errorCode(error) }); process.exitCode = 1; });
