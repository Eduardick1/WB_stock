#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { createApplication } from './bootstrap.js';
import { runExitCode } from './application/sync-once.js';
import { AppError, errorCode } from './domain/model.js';
import { loadSettings } from './infrastructure/config.js';
import { writeJson } from './infrastructure/safety.js';
import { acquireOwnership } from './infrastructure/sqlite/ownership.js';
import { SqliteStore } from './infrastructure/sqlite/store.js';

export async function main(options:{args?:string[];createApp?:typeof createApplication;environ?:NodeJS.ProcessEnv;onReady?:(app:ReturnType<typeof createApplication>)=>Promise<void>}={}): Promise<void> {
  let args: ReturnType<typeof parseArgs>;
  try { args = parseArgs({ ...(options.args?{args:options.args}:{}),allowPositionals: true, options: { once: { type: 'boolean' }, 'dry-run': { type: 'boolean' }, online: { type: 'boolean' }, 'env-file': { type: 'string' },'resume-auth':{type:'boolean'},'retry-position':{type:'string'} } }); }
  catch { throw new AppError('invalid_cli_arguments'); }
  const command = args.positionals[0] ?? 'serve';
  if (!['serve', 'sync', 'migrate','reconcile'].includes(command) || args.positionals.length > 1) throw new AppError('invalid_cli_command');
  if (['sync','reconcile'].includes(command) && args.values['once'] !== true || !['sync','reconcile'].includes(command) && (args.values['once'] || args.values['dry-run'] || args.values['resume-auth'] || args.values['retry-position'])) throw new AppError('flags_require_sync_once');
  if(args.values['dry-run']&&(args.values['resume-auth']||args.values['retry-position']))throw new AppError('dry_run_cannot_resume');
  const retryRaw=args.values['retry-position'];const retryPosition=typeof retryRaw==='string'&&/^[1-9][0-9]*$/.test(retryRaw)?Number(retryRaw):undefined;
  if(retryRaw!==undefined&&(!Number.isSafeInteger(retryPosition)||!retryPosition))throw new AppError('invalid_retry_position');
  const envFile = args.values['env-file'];
  const settings = loadSettings({ ...(typeof envFile === 'string' ? { envFile } : {}),...(options.environ?{environ:options.environ}:{}), online: args.values['online'] === true, sourceRequired: command !== 'migrate' });
  if (command === 'migrate') {
    const release = acquireOwnership(settings.dbPath);
    try { const state = new SqliteStore(settings.dbPath); state.close(); writeJson({ status: 'ok', operation: 'migrate' }); } finally { release(); }
    return;
  }
  const app = (options.createApp??createApplication)(args.values['dry-run']===true?{...settings,writesEnabled:false}:settings); let signalCode = 0;
  try{await options.onReady?.(app);}catch(error){await app.close();throw error;}
  const stop = (signal: 'SIGINT' | 'SIGTERM') => {
    signalCode = signal === 'SIGINT' ? 130 : 143;
    void app.close().then(() => { process.exitCode = command === 'serve' ? 0 : signalCode; }).catch(() => { process.exitCode = 1; });
  };
  const onInt = () => stop('SIGINT'); const onTerm = () => stop('SIGTERM');
  process.once('SIGINT', onInt); process.once('SIGTERM', onTerm);
  if (command === 'serve') {
    try { const address = await app.listen(); writeJson({ event: 'listening', address, canWriteWb: settings.writesEnabled }); }
    catch (error) { await app.close(); throw error; }
  } else {
    try { const run = await app.run(args.values['dry-run'] === true ? 'dry-run' : 'normal', 'cli',{reconcile:command==='reconcile',resumeAuth:args.values['resume-auth']===true,...(retryPosition?{retryPosition}:{})}); writeJson(run); process.exitCode = signalCode || runExitCode(run); }
    finally { await app.close(); process.removeListener('SIGINT', onInt); process.removeListener('SIGTERM', onTerm); }
  }
}
if(import.meta.main)main().catch(error => { writeJson({ status: 'error', code: errorCode(error) }); process.exitCode = 1; });
