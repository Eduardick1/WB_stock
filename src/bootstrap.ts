import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { createSyncOnce } from './application/sync-once.js';
import type { SourceReader, WbReader } from './application/ports.js';
import { AppError, errorCode } from './domain/model.js';
import type { RunMode, RunReport, RunTrigger } from './domain/model.js';
import type { Settings } from './infrastructure/config.js';
import { CsvSource } from './infrastructure/csv-source.js';
import { SqliteStore } from './infrastructure/sqlite/store.js';
import { acquireOwnership } from './infrastructure/sqlite/ownership.js';
import { ReadOnlyWbClient } from './infrastructure/wb-client.js';
import { createLogger, loadToken } from './infrastructure/safety.js';
import { createServer } from './delivery/server.js';
import { checkPrivateAccess } from './infrastructure/private-access.js';
import type { Logger } from 'pino';

export function createApplication(settings: Settings, overrides: { source?: SourceReader; wb?: WbReader | null; now?: () => Date; logger?: Logger } = {}) {
  const now = overrides.now ?? (() => new Date());
  if (overrides.wb === undefined && settings.readsEnabled && !checkPrivateAccess(settings.tokenFile).ok) throw new AppError('credential_permissions_invalid');
  // Credential errors occur before any database or ownership file is created.
  const logger = overrides.logger ?? createLogger();
  const wb = overrides.wb !== undefined ? overrides.wb : settings.readsEnabled ? new ReadOnlyWbClient(settings, loadToken(settings.tokenFile),{logger}) : null;
  const release = acquireOwnership(settings.dbPath);
  let state: SqliteStore;
  try { state = new SqliteStore(settings.dbPath); state.recoverInterrupted(now().toISOString()); } catch (error) { release(); throw error; }
  const server = createServer(state, logger);
  const execute = createSyncOnce({ source: overrides.source ?? new CsvSource(now), state, wb, now, createId: randomUUID });
  let timer: ReturnType<typeof setInterval> | undefined;
  let current: { promise: Promise<RunReport>; controller: AbortController } | null = null;
  let stopping = false; let closePromise: Promise<void> | undefined;
  function run(mode: RunMode, trigger: RunTrigger): Promise<RunReport> {
    if (stopping) return Promise.reject(new AppError('service_stopping'));
    if (current) return Promise.reject(new AppError('sync_already_running'));
    const controller = new AbortController();
    const promise = execute({ mode, trigger, path: settings.csvPath, manifestPath: settings.manifestPath, warehouseId: settings.warehouseId, signal: controller.signal, catalogRefreshMs: settings.catalogRefreshMs })
      .then(result => { logger.info({ event: 'run_finished', runId: result.id, status: result.status, counts: result.counts }); return result; })
      .finally(() => { current = null; });
    current = { promise, controller }; return promise;
  }
  function tick() {
    if (current || stopping) return;
    void run('normal', 'timer').catch(error => logger.error({ event: 'timer_error', code: errorCode(error) }));
  }
  async function listen(withTimer = true): Promise<string> {
    const address = await server.listen({ host: settings.host, port: settings.port });
    if (withTimer) { tick(); timer = setInterval(tick, settings.intervalMs); timer.unref(); }
    return address;
  }
  function close(): Promise<void> {
    closePromise ??= (async () => {
      stopping = true; if (timer) clearInterval(timer);
      const active = current;
      if (active) {
        const grace = new AbortController();
        try {
          const finished = await Promise.race([active.promise.then(() => true, () => true), delay(settings.shutdownMs, false, { signal: grace.signal })]);
          if (!finished) { active.controller.abort(); await active.promise.catch(() => undefined); }
        } finally { grace.abort(); }
      }
      try { await server.close(); } finally { try { state.close(); } finally { release(); } }
    })();
    return closePromise;
  }
  return { state, server, run, listen, close };
}
