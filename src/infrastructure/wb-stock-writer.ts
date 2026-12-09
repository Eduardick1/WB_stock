import type { WbWriter } from '../application/ports.js';
import { AppError, abortIfNeeded, errorCode } from '../domain/model.js';
import type { StockBatch, WbFailure, WriteAttempt } from '../domain/model.js';
import { validateStockBatch } from '../domain/stock-batches.js';
import type { Settings } from './config.js';
import { ReadOnlyWbClient } from './wb-client.js';
import { WbHttp, WbHttpError } from './wb-http.js';
import type { WbClientOptions } from './wb-http.js';

function failure(error: unknown): WbFailure {
  return error instanceof WbHttpError ? error.failure : { code:errorCode(error),kind:'protocol' };
}
/** Isolated API capability. Not constructed by the production bootstrap. */
export class WbStockWriter implements WbWriter {
  readonly #http: WbHttp; readonly #reader: ReadOnlyWbClient;
  constructor(private readonly settings: Settings, token: string, options: WbClientOptions = {}) {
    this.#http = new WbHttp(settings,token,'stock-write',options);
    this.#reader = new ReadOnlyWbClient(settings,token,{...options,limits:this.#http.limits});
  }
  async writeBatch(input: StockBatch, signal: AbortSignal): Promise<WriteAttempt> {
    validateStockBatch(input);
    if (this.settings.warehouseId === null || input.warehouseId !== this.settings.warehouseId) throw new AppError('stock_batch_scope_mismatch');
    const batch: StockBatch = {warehouseId:input.warehouseId,stocks:input.stocks.map(s=>({...s}))};
    abortIfNeeded(signal);
    let warehouses;
    try { warehouses = await this.#reader.readWarehouses(signal); }
    catch (error) { abortIfNeeded(signal); const reason = failure(error); return {delivery:reason.kind === 'auth' || reason.kind === 'data' ? 'rejected' : 'deferred',verification:'not_requested',observations:[],error:reason}; }
    const warehouse = warehouses.find(w=>w.id === batch.warehouseId);
    const scope = !warehouse ? 'configured_warehouse_not_found' : warehouse.deliveryType !== 1 ? 'warehouse_not_fbs' : warehouse.isDeleting !== false || warehouse.isProcessing !== false ? 'warehouse_not_ready' : null;
    if (scope) return {delivery:'rejected',verification:'not_requested',observations:[],error:{code:scope,kind:'scope'}};
    const result: WriteAttempt = {delivery:'accepted',verification:'not_requested',observations:[]};
    try { await this.#http.request('PUT','marketplace','/api/v3/stocks/'+batch.warehouseId,{stocks:batch.stocks},signal); }
    catch (error) {
      const reason = failure(error); result.error = reason;
      result.delivery = reason.kind === 'rate_limit' ? 'deferred' : reason.kind === 'auth' || reason.kind === 'data' ? 'rejected' : 'unknown';
      if (result.delivery !== 'unknown') return result;
    }
    try {
      result.observations = await this.#reader.readStocks(batch.warehouseId,batch.stocks.map(s=>s.chrtId),signal);
      const observed = new Map(result.observations.map(s=>[s.chrtId,s.amount]));
      result.verification = batch.stocks.every(s=>observed.has(s.chrtId) && observed.get(s.chrtId) === s.amount) ? 'matched' : 'mismatch';
    } catch (error) { result.verification = 'unavailable'; result.verificationError = failure(error); }
    return result;
  }
}
