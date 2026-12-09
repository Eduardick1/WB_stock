import type { WbReader } from '../application/ports.js';
import { AppError, abortIfNeeded, isId, isRecord } from '../domain/model.js';
import type { Catalog, Observation, WarehouseInfo } from '../domain/model.js';
import type { ApiCategory, Settings } from './config.js';
import { JWT_PATTERN } from './safety.js';
import { WbHttp, readAllowed } from './wb-http.js';
import type { WbClientOptions } from './wb-http.js';
export { RateLimiter, sleep } from './wb-http.js';
export type { Sleep, WbClientOptions } from './wb-http.js';

export function validateWarehouses(body: unknown): WarehouseInfo[] {
  if (!Array.isArray(body)) throw new AppError('warehouse_schema_mismatch');
  return body.map(value => {
    if (!isRecord(value) || !isId(value['id'])) throw new AppError('warehouse_schema_mismatch');
    for (const key of ['isDeleting','isProcessing']) if (value[key] !== undefined && typeof value[key] !== 'boolean') throw new AppError('warehouse_schema_mismatch');
    if (value['deliveryType'] !== undefined && !isId(value['deliveryType'])) throw new AppError('warehouse_schema_mismatch');
    return { id:value['id'], deliveryType:typeof value['deliveryType'] === 'number' ? value['deliveryType'] : null,
      isDeleting:typeof value['isDeleting'] === 'boolean' ? value['isDeleting'] : null,
      isProcessing:typeof value['isProcessing'] === 'boolean' ? value['isProcessing'] : null };
  });
}
export function validateCatalogPage(body: unknown): { sizes: Catalog['sizes']; count: number; total: number; cursor: { updatedAt: string; nmID: number } | null } {
  if (!isRecord(body) || !Array.isArray(body['cards']) || !isRecord(body['cursor'])) throw new AppError('catalog_schema_mismatch');
  const sizes: Catalog['sizes'] = [];
  for (const card of body['cards']) {
    if (!isRecord(card) || !isId(card['nmID']) || !Array.isArray(card['sizes'])) throw new AppError('catalog_schema_mismatch');
    for (const size of card['sizes']) {
      if (!isRecord(size) || !isId(size['chrtID']) || !Array.isArray(size['skus']) || !size['skus'].every(v => typeof v === 'string' && v.length > 0 && v.match(JWT_PATTERN) === null)) throw new AppError('size_schema_mismatch');
      sizes.push({ chrtId:size['chrtID'], barcodes:size['skus'] as string[] });
    }
  }
  const cursor = body['cursor']; const total = cursor['total'];
  if (typeof total !== 'number' || !Number.isSafeInteger(total) || total < 0 || total !== body['cards'].length || total > 100) throw new AppError('catalog_total_mismatch');
  return { sizes,count:body['cards'].length,total,
    cursor:typeof cursor['updatedAt'] === 'string' && cursor['updatedAt'].length > 0 && isId(cursor['nmID']) ? { updatedAt:cursor['updatedAt'],nmID:cursor['nmID'] } : null };
}
export function validateStocks(body: unknown, requested?: ReadonlySet<number>): { observations: Observation[]; duplicates: number } {
  if (!isRecord(body) || !Array.isArray(body['stocks'])) throw new AppError('stock_schema_mismatch');
  const amounts = new Map<number, number>(); let duplicates = 0;
  for (const stock of body['stocks']) {
    if (!isRecord(stock) || !isId(stock['chrtId']) || typeof stock['amount'] !== 'number' || !Number.isSafeInteger(stock['amount']) || stock['amount'] < 0) throw new AppError('stock_schema_mismatch');
    const id = stock['chrtId']; const amount = stock['amount'];
    if (requested && !requested.has(id)) throw new AppError('unexpected_size_in_stock_response');
    if (amounts.has(id)) { if (amounts.get(id) !== amount) throw new AppError('conflicting_stock_observations'); duplicates++; }
    amounts.set(id,amount);
  }
  return { observations:[...amounts].map(([chrtId,amount]) => ({chrtId,amount})),duplicates };
}
export class ReadOnlyWbClient implements WbReader {
  readonly #http: WbHttp;
  private readonly now: () => Date;
  constructor(private readonly settings: Settings, token: string, options: WbClientOptions = {}) { this.#http = new WbHttp(settings,token,'read',options); this.now = options.now ?? (()=>new Date()); }
  async request(method: string, category: ApiCategory, path: string, payload: unknown, signal: AbortSignal): Promise<unknown> {
    if (!readAllowed(method,category,path)) throw new AppError('request_not_in_read_only_allowlist');
    return this.#http.request(method,category,path,payload,signal);
  }
  async readWarehouses(signal: AbortSignal): Promise<WarehouseInfo[]> { return validateWarehouses(await this.request('GET','marketplace','/api/v3/warehouses',undefined,signal)); }
  async readCatalog(signal: AbortSignal): Promise<Catalog> {
    const sizes = new Map<number,Set<string>>(); let cursor: {updatedAt:string;nmID:number} | null = null;
    const seen = new Set<string>();
    for (let page = 0; page < 10000; page++) {
      const body = await this.request('POST','content','/content/v2/get/cards/list',{settings:{sort:{ascending:true},cursor:{limit:100,...cursor},filter:{withPhoto:-1}}},signal);
      const result = validateCatalogPage(body);
      for (const size of result.sizes) { const aliases = sizes.get(size.chrtId) ?? new Set<string>(); for (const barcode of size.barcodes) aliases.add(barcode); sizes.set(size.chrtId,aliases); }
      if (result.total < 100) return { fetchedAt:this.now().toISOString(),sizes:[...sizes].map(([chrtId,barcodes]) => ({chrtId,barcodes:[...barcodes]})) };
      if (!result.cursor || seen.has(JSON.stringify(result.cursor))) throw new AppError('catalog_cursor_not_progressing');
      cursor = result.cursor; seen.add(JSON.stringify(cursor));
    }
    throw new AppError('catalog_page_limit');
  }
  async readStocks(warehouse: number, rawIds: readonly number[], signal: AbortSignal): Promise<Observation[]> {
    abortIfNeeded(signal);
    const ids = [...new Set(rawIds)]; if (!isId(warehouse) || !ids.every(isId)) throw new AppError('invalid_stock_read_batch');
    const chunks: number[][] = []; for (let i = 0; i < ids.length; i += this.settings.batchSize) chunks.push(ids.slice(i,i+this.settings.batchSize));
    let index = 0; const result: Observation[] = []; const cancel = new AbortController(); const combined = AbortSignal.any([signal,cancel.signal]);
    const workers = Array.from({length:Math.min(this.settings.concurrency,chunks.length)},async () => {
      while (index < chunks.length) {
        const chunk = chunks[index++]; if (!chunk) return;
        const body = await this.request('POST','marketplace','/api/v3/stocks/'+warehouse,{chrtIds:chunk},combined);
        for (const observation of validateStocks(body,new Set(chunk)).observations) result.push(observation);
      }
    });
    try { await Promise.all(workers); } catch (error) { cancel.abort(); await Promise.allSettled(workers); throw error; }
    return result;
  }
}
