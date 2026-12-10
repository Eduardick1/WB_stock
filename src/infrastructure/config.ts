import { existsSync, readFileSync, realpathSync } from 'node:fs';
import { resolve, relative, isAbsolute } from 'node:path';
import { fileURLToPath } from 'node:url';
import { AppError } from '../domain/model.js';

export const ROOT = fileURLToPath(new URL('../../../', import.meta.url));
export const API_URLS = { content: 'https://content-api.essentq.ru', marketplace: 'https://marketplace-api.essentq.ru', common: 'https://common-api.essentq.ru' };
export type ApiCategory = keyof typeof API_URLS;
export interface Settings {
  root: string; csvPath: string; manifestPath: string; dbPath: string; tokenFile: string; urls: Record<ApiCategory, string>;
  warehouseId: number | null; readsEnabled: boolean; intervalMs: number; catalogRefreshMs: number; host: string; port: number;
  requestsPerMinute: number; burst: number; concurrency: number; batchSize: number; requestTimeoutMs: number; shutdownMs: number;
  writesEnabled: boolean; accountId: string; sourceMaxAgeMs: number;
}
export function readEnvFile(path: string): Record<string, string> {
  let text: string;
  try { text = readFileSync(path, 'utf8').replace(/^\uFEFF/, ''); } catch { throw new AppError('env_file_unreadable'); }
  const values: Record<string, string> = {};
  for (let line of text.split(/\r?\n/)) {
    line = line.trim(); if (!line || line.startsWith('#')) continue;
    const match = /^([A-Z][A-Z0-9_]*)\s*=(.*)$/.exec(line);
    if (!match || !match[1] || match[2] === undefined || Object.hasOwn(values, match[1])) throw new AppError('invalid_env_assignment');
    let value = match[2].trim();
    if (value.startsWith('"') || value.startsWith("'")) {
      if (value.length < 2 || value.at(-1) !== value[0]) throw new AppError('invalid_env_quote');
      value = value.slice(1, -1);
    }
    values[match[1]] = value;
  }
  return values;
}
export function within(path: string, parent: string): boolean {
  const rel = relative(parent, path); return rel === '' || (!rel.startsWith('..') && !isAbsolute(rel));
}
export function canonical(path: string): string { const full = resolve(path); return existsSync(full) ? realpathSync(full) : full; }
export function validateUrl(category: ApiCategory, value: string): string {
  let url: URL;
  try { url = new URL(value); } catch { throw new AppError('api_address_outside_training_allowlist'); }
  if (url.protocol !== 'https:' || url.hostname !== new URL(API_URLS[category]).hostname || url.port || url.username || url.password || url.pathname !== '/' || url.search || url.hash)
    throw new AppError('api_address_outside_training_allowlist');
  return url.origin;
}
export function loadSettings(options: { envFile?: string | false; environ?: NodeJS.ProcessEnv; root?: string; sourceRequired?: boolean; online?: boolean } = {}): Settings {
  const root = resolve(options.root ?? ROOT);
  const envPath = options.envFile === false ? undefined : options.envFile ?? (existsSync(resolve(root, '.env')) ? resolve(root, '.env') : undefined);
  const values: NodeJS.ProcessEnv = { ...(envPath ? readEnvFile(envPath) : {}), ...(options.environ ?? process.env) };
  function integer(key: string, fallback: number, min: number, max: number): number {
    const raw = values[key]; const value = raw === undefined ? fallback : /^[0-9]+$/.test(raw) ? Number(raw) : NaN;
    if (!Number.isSafeInteger(value) || value < min || value > max) throw new AppError(`invalid_${key.toLowerCase()}`);
    return value;
  }
  const path = (value: string): string => canonical(resolve(root, value));
  const csvPath = values['STOCKS_CSV_PATH']?.trim() ?? '';
  if ((options.sourceRequired ?? true) && !csvPath) throw new AppError('stocks_csv_path_required');
  const csv = csvPath ? path(csvPath) : '';
  const manifestPath = path(values['STOCKS_MANIFEST_PATH']?.trim() || `${csv || path('.local/exchange/stocks.csv')}.ready.json`);
  if (csv && within(csv, path('tests/fixtures'))) throw new AppError('test_fixture_is_not_a_working_source');
  const tokenFile = path(values['WB_TOKEN_FILE'] || '.local/secrets/wb-token.md');
  const dbPath = path(values['STATE_DB_PATH'] || '.local/state/stocks.sqlite3');
  if (dbPath.startsWith('\\\\') || within(dbPath, path('tests/fixtures')) || within(dbPath, path('.local/secrets')) || dbPath === csv || dbPath === tokenFile || csv === tokenFile)
    throw new AppError('unsafe_state_or_source_path');
  if (csv && within(csv, path('.local/secrets'))) throw new AppError('unsafe_state_or_source_path');
  if (manifestPath === csv || manifestPath === dbPath || manifestPath === tokenFile || within(manifestPath, path('.local/secrets')) || within(manifestPath, path('tests/fixtures'))) throw new AppError('unsafe_state_or_source_path');
  const rawWarehouse = values['WB_WAREHOUSE_ID']?.trim() ?? '';
  const warehouseId = rawWarehouse ? integer('WB_WAREHOUSE_ID', 0, 1, Number.MAX_SAFE_INTEGER) : null;
  const rawReads = values['WB_READS_ENABLED'] ?? 'false';
  if (!['true', 'false'].includes(rawReads)) throw new AppError('invalid_wb_reads_enabled');
  const readsEnabled = options.online === true || rawReads === 'true';
  const rawWrites=values['WB_WRITES_ENABLED']??'false';
  if(!['true','false'].includes(rawWrites))throw new AppError('invalid_wb_writes_enabled');
  const writesEnabled=rawWrites==='true';const accountId=values['WB_ACCOUNT_ID']?.trim()??'';
  if(writesEnabled&&(!accountId||!readsEnabled||warehouseId===null))throw new AppError('writes_require_account_warehouse_and_reads');
  if(accountId&&!/^[a-zA-Z0-9_-]{1,80}$/.test(accountId))throw new AppError('invalid_wb_account_id');
  if (readsEnabled && warehouseId === null) throw new AppError('warehouse_id_required_for_online_probe');
  const urls = Object.fromEntries(Object.entries(API_URLS).map(([category, fallback]) => [category, validateUrl(category as ApiCategory, values[`WB_${category.toUpperCase()}_BASE_URL`] ?? fallback)])) as Record<ApiCategory, string>;
  return { root, csvPath: csv, manifestPath, dbPath, tokenFile, urls, warehouseId, readsEnabled,writesEnabled,accountId,sourceMaxAgeMs:3600000,
    intervalMs: integer('SYNC_INTERVAL_SECONDS', 60, 1, 86400) * 1000,
    catalogRefreshMs: integer('CATALOG_REFRESH_SECONDS', 600, 1, 86400) * 1000,
    host: values['HTTP_HOST'] || '127.0.0.1', port: integer('HTTP_PORT', 3000, 0, 65535),
    requestsPerMinute: integer('WB_REQUESTS_PER_MINUTE', 60, 1, 300), burst: integer('WB_BURST', 1, 1, 20),
    concurrency: integer('WB_CONCURRENCY', 4, 1, 20), batchSize: integer('WB_BATCH_SIZE', 1000, 1, 1000),
    requestTimeoutMs: integer('WB_REQUEST_TIMEOUT_MS', 20000, 1, 300000), shutdownMs: integer('SHUTDOWN_TIMEOUT_MS', 10000, 1, 60000) };
}
