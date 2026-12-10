import { setTimeout as delay } from 'node:timers/promises';
import { randomUUID } from 'node:crypto';
import type { Logger } from 'pino';
import { AppError, abortIfNeeded, isId, isRecord } from '../domain/model.js';
import type { WbFailure } from '../domain/model.js';
import { validateStockBatch } from '../domain/stock-batches.js';
import type { StockBatch } from '../domain/model.js';
import { validateUrl } from './config.js';
import type { ApiCategory, Settings } from './config.js';
import { registerSecret } from './safety.js';

export type Sleep = (milliseconds: number, signal: AbortSignal) => Promise<void>;
export const sleep: Sleep = async (ms, signal) => { try { await delay(ms, undefined, { signal }); } catch { throw new AppError('interrupted'); } };
export class RateLimiter {
  private tail = Promise.resolve(); private tokens: number; private last: number; private until = 0;
  constructor(private readonly rate: number, private readonly burst: number, private readonly now = () => performance.now(), private readonly pause: Sleep = sleep) {
    this.tokens = burst; this.last = now();
  }
  acquire(signal: AbortSignal): Promise<void> {
    const turn = this.tail.then(async () => {
      abortIfNeeded(signal);
      const cooldown = this.until - this.now(); if (cooldown > 0) await this.pause(cooldown, signal);
      const now = this.now(); this.tokens = Math.min(this.burst, this.tokens + (now - this.last) * this.rate / 60000); this.last = now;
      if (this.tokens < 1) { await this.pause(Math.ceil((1 - this.tokens) * 60000 / this.rate), signal); this.tokens = 1; this.last = this.now(); }
      this.tokens--;
    });
    this.tail = turn.catch(() => undefined); return turn;
  }
  penalize(): void { this.tokens -= 9; }
  cooldown(ms: number): void { this.until = Math.max(this.until, this.now() + ms); }
}
export interface WbLimits { content: RateLimiter; marketplace: RateLimiter; }
export interface WbClientOptions {
  transport?: typeof fetch; pause?: Sleep; now?: () => Date; clock?: () => number; limits?: WbLimits; logger?: Logger;
  maxReadAttempts?: number;
  context?:()=>{runId:string|null;sourceVersion:number|null};
  semaphore?: RequestSemaphore;
  accountGate?: () => boolean;
  onFailure?: (failure:WbFailure) => void;
  random?:()=>number;
  timeout?:(milliseconds:number)=>{signal:AbortSignal;cancel:()=>void};
}
export class RequestSemaphore {
  private active=0;private waiters:{resolve:()=>void;reject:()=>void;signal:AbortSignal;abort:()=>void}[]=[];
  constructor(private readonly limit:number){}
  async acquire(signal:AbortSignal):Promise<()=>void>{
    abortIfNeeded(signal);
    if(this.active>=this.limit)await new Promise<void>((resolve,reject)=>{
      const waiter={resolve,reject:()=>reject(new AppError('interrupted')),signal,abort:()=>{}};
      waiter.abort=()=>{this.waiters=this.waiters.filter(w=>w!==waiter);waiter.reject();};
      signal.addEventListener('abort',waiter.abort,{once:true});this.waiters.push(waiter);
    });else this.active++;
    let released=false;return ()=>{if(released)return;released=true;const next=this.waiters.shift();if(next){next.signal.removeEventListener('abort',next.abort);next.resolve();}else this.active--;};
  }
}
export class WbHttpError extends AppError {
  constructor(readonly failure: WbFailure) { super(failure.code); }
}
const remoteCodes = new Set(['IncorrectRequestBody','IncorrectRequest','IncorrectParameter','SKUUploadDisabled','AccessDenied','StocksUpdateBlock','WarehouseStocksUpdateBlock','UploadDataLimit','CargoWarehouseRestrictionMGT','CargoWarehouseRestrictionSGT','CargoWarehouseRestrictionSGTKGTPlus','CargoWarehouseRestrictionKGTPlus','NotFound','StoreIsProcessing','DeliveryTypeRestriction','SubjectRestriction','TnvedRequired']);
export function readAllowed(method: string, category: ApiCategory, path: string): boolean {
  return method === 'GET' && category === 'marketplace' && path === '/api/v3/warehouses'
    || method === 'POST' && category === 'content' && path === '/content/v2/get/cards/list'
    || method === 'POST' && category === 'marketplace' && /^\/api\/v3\/stocks\/[1-9][0-9]*$/.test(path) && isId(Number(path.split('/').at(-1)));
}
function retryDelay(headers: Headers, now: Date): number {
  let result = 0;
  for (const name of ['X-Ratelimit-Retry','Retry-After']) {
    const hint = headers.get(name); if (!hint) continue;
    const value = /^[0-9]+$/.test(hint) ? Number(hint) * 1000 : name === 'Retry-After' && /^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), [0-9]{2} [A-Z][a-z]{2} [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} GMT$/.test(hint) && Number.isFinite(Date.parse(hint)) ? Math.max(0, Date.parse(hint) - now.getTime()) : NaN;
    if (!Number.isSafeInteger(value) || value > 2_147_480_000) throw new AppError('retry_delay_out_of_range');
    result = Math.max(result, value);
  }
  return result;
}
async function jsonBody(response: Response, signal: AbortSignal): Promise<unknown> {
  let raw = ''; let bytes = 0;
  try {
    if (!response.body) throw new AppError('invalid_json_response');
    const reader = response.body.getReader(); const decoder = new TextDecoder('utf8', { fatal: true });
    try { while (true) {
      abortIfNeeded(signal); const part = await reader.read().catch(()=>{throw new AppError('response_read_failed');}); if (part.done) break;
      bytes += part.value.byteLength; if (bytes > 8 * 1024 * 1024) throw new AppError('response_too_large');
      raw += decoder.decode(part.value, { stream: true });
    } raw += decoder.decode(); } finally { await reader.cancel().catch(() => undefined); reader.releaseLock(); }
    return JSON.parse(raw) as unknown;
  } catch (error) { abortIfNeeded(signal); throw error instanceof AppError ? error : new AppError('invalid_json_response'); }
}
function errorDetails(body: unknown, requested: ReadonlySet<number>): Pick<WbFailure, 'remoteCodes' | 'affectedIds'> {
  const codes = new Set<string>(); const ids = new Set<number>();
  for (const entry of Array.isArray(body) ? body : [body]) if (isRecord(entry)) {
    if (typeof entry['code'] === 'string' && remoteCodes.has(entry['code'])) codes.add(entry['code']);
    if (Array.isArray(entry['data'])) for (const item of entry['data']) if (isRecord(item) && isId(item['chrtId']) && requested.has(item['chrtId'])) ids.add(item['chrtId']);
  }
  return { remoteCodes: [...codes], affectedIds: [...ids] };
}
export class WbHttp {
  readonly limits: WbLimits;
  private readonly transport: typeof fetch; private readonly pause: Sleep; private readonly now: () => Date;
  constructor(private readonly settings: Settings, private readonly token: string, private readonly capability: 'read' | 'stock-write', private readonly options: WbClientOptions = {}) {
    for (const category of ['content','marketplace','common'] as const) validateUrl(category, settings.urls[category]);
    registerSecret(token); this.transport = options.transport ?? fetch; this.pause = options.pause ?? sleep; this.now = options.now ?? (() => new Date());
    this.limits = options.limits ?? { content: new RateLimiter(Math.min(settings.requestsPerMinute,80),Math.min(settings.burst,5),options.clock,this.pause), marketplace: new RateLimiter(settings.requestsPerMinute,settings.burst,options.clock,this.pause) };
  }
  async request(method: string, category: ApiCategory, path: string, payload: unknown, signal: AbortSignal,beforeSend?:()=>boolean): Promise<unknown> {
    const write = method === 'PUT' && category === 'marketplace' && this.settings.warehouseId !== null && path === '/api/v3/stocks/' + this.settings.warehouseId;
    if (!readAllowed(method,category,path) && !(this.capability === 'stock-write' && write)) throw new AppError('request_not_in_allowlist');
    if (write) {
      if (!isRecord(payload) || Object.keys(payload).some(k=>k !== 'stocks')) throw new AppError('invalid_stock_write_batch');
      validateStockBatch({warehouseId:this.settings.warehouseId,stocks:payload['stocks']} as StockBatch);
    }
    if (method === 'POST' && path.includes('/stocks/') && (!isRecord(payload) || Object.keys(payload).length !== 1 || Object.keys(payload).some(k => k !== 'chrtIds') || !Array.isArray(payload['chrtIds']) || payload['chrtIds'].length < 1 || payload['chrtIds'].length > 1000 || !payload['chrtIds'].every(isId))) throw new AppError('invalid_stock_read_batch');
    const requested = new Set<number>();
    if (isRecord(payload)) for (const item of Array.isArray(payload['stocks']) ? payload['stocks'] : Array.isArray(payload['chrtIds']) ? payload['chrtIds'] : []) {
      const id = isRecord(item) ? item['chrtId'] : item; if (isId(id)) requested.add(id);
    }
    const limiter = category === 'content' ? this.limits.content : this.limits.marketplace;
    const encoded = payload === undefined ? undefined : JSON.stringify(payload);
    const attempts=write?1:this.options.maxReadAttempts??5;
    for (let attempt = 0; attempt < attempts; attempt++) {
      const release=await this.options.semaphore?.acquire(signal);
      let timeout:ReturnType<NonNullable<WbClientOptions['timeout']>>|undefined;
      try {
      if(this.options.accountGate && !this.options.accountGate())throw new AppError('account_paused');
      await limiter.acquire(signal); abortIfNeeded(signal);
      if(this.options.accountGate && !this.options.accountGate())throw new AppError('account_paused');
      if(beforeSend && !beforeSend())throw new AppError('superseded');
      let response: Response;
      timeout=this.options.timeout?.(this.settings.requestTimeoutMs);
      const requestSignal = AbortSignal.any([signal, timeout?.signal??AbortSignal.timeout(this.settings.requestTimeoutMs)]);
      const started=(this.options.clock??performance.now.bind(performance))();
      const event={method,path,attempt:attempt+1,requestId:randomUUID(),...(this.options.context?.()??{runId:null,sourceVersion:null})};
      const elapsed=()=>Math.max(0,(this.options.clock??performance.now.bind(performance))()-started);
      try {
        this.options.logger?.info({ event:'wb_request',...event });
        response = await this.transport(this.settings.urls[category] + path, { method, redirect:'manual',
          headers:{ Authorization:this.token,'Content-Type':'application/json' }, ...(encoded === undefined ? {} : {body:encoded}),signal:requestSignal });
      } catch {
        this.options.logger?.info({event:'wb_network_error',...event,durationMs:elapsed(),code:'network_error'});
        abortIfNeeded(signal);
        if (write || attempt === attempts-1) throw new WbHttpError({code:'network_error',kind:'temporary'});
        await this.pause(1000 * 2 ** attempt + Math.floor(Math.random()*250),signal); continue;
      }
      this.options.logger?.info({event:'wb_response',...event,status:response.status,durationMs:elapsed()});
      if (response.status >= 400 && response.status < 500 && category === 'marketplace') limiter.penalize();
      if (response.status === (write ? 204 : 200)) {
        if (write) { await response.body?.cancel(); return undefined; }
        try { return await jsonBody(response,requestSignal); }
        catch(error) {
          abortIfNeeded(signal);
          if (!requestSignal.aborted && !(error instanceof AppError && error.code === 'response_read_failed')) throw error;
          if (attempt === attempts-1) throw new WbHttpError({code:'network_error',kind:'temporary'});
          await this.pause(1000 * 2 ** attempt + Math.floor(Math.random()*250),signal); continue;
        }
      }
      const status = response.status;
      let serverDelay = 0;
      try { if (status === 429 || status >= 500) serverDelay = retryDelay(response.headers,this.now()); }
      catch (error) { await response.body?.cancel();const failure:WbFailure={code:error instanceof AppError?error.code:'retry_delay_out_of_range',kind:status===429?'rate_limit':'temporary',status};this.options.onFailure?.(failure);throw new WbHttpError(failure); }
      const wait = Math.max(serverDelay,1000 * 2 ** attempt) + Math.floor((this.options.random??Math.random)()*250);
      if (status === 429) limiter.cooldown(wait);
      const body = await jsonBody(response,requestSignal).catch(() => undefined);
      const failure: WbFailure = { code:'http_' + status,kind:status === 401 || status === 403 ? 'auth' : status === 429 ? 'rate_limit' : status >= 500 ? 'temporary' : status >= 400 ? 'data' : 'protocol',status,...errorDetails(body,requested),
        ...(status === 429 ? {retryAt:new Date(this.now().getTime()+wait).toISOString()} : {}) };
      this.options.onFailure?.(failure);
      if (!write && (status === 429 || status >= 500) && attempt < attempts-1) { await this.pause(wait,signal); continue; }
      throw new WbHttpError(failure);
      } finally {timeout?.cancel();release?.();}
    }
    throw new AppError('retry_exhausted');
  }
}
