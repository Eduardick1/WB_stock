import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { ROOT, loadSettings } from '../infrastructure/config.js';
import { ReadOnlyWbClient, validateCatalogPage, validateStocks, validateWarehouses } from '../infrastructure/wb-client.js';
import { loadToken, writeJson } from '../infrastructure/safety.js';
import { AppError, errorCode, isRecord } from '../domain/model.js';
import { checkPrivateAccess } from '../infrastructure/private-access.js';
import { createWbSimulator } from './wb-simulator.js';
import { WbStockWriter } from '../infrastructure/wb-stock-writer.js';
import { RateLimiter } from '../infrastructure/wb-http.js';

export async function checkOffline(): Promise<Record<string, unknown>> {
  const fixture: unknown = JSON.parse(readFileSync(resolve(ROOT, 'tests/fixtures/contracts/wb-read.json'), 'utf8'));
  if (!isRecord(fixture) || fixture['synthetic'] !== true) throw new AppError('invalid_contract_fixture');
  const warehouses = validateWarehouses(fixture['warehouses']); const catalog = validateCatalogPage(fixture['catalog']);
  const stocks = validateStocks(fixture['stocks'], new Set(catalog.sizes.map(s => s.chrtId)));
  const simulator=createWbSimulator({warehouses,pages:[fixture['catalog']]}); await simulator.start();
  let elapsed=0; const pause=async(ms:number)=>{elapsed+=ms;};
  const settings=loadSettings({root:ROOT,envFile:false,sourceRequired:false,environ:{WB_READS_ENABLED:'false',WB_WAREHOUSE_ID:'1'}});
  const options={transport:simulator.transport,pause,clock:()=>elapsed,now:()=>new Date(Date.UTC(2026,11,10)+elapsed),
    limits:{content:new RateLimiter(80,5,()=>elapsed,pause),marketplace:new RateLimiter(300,20,()=>elapsed,pause)}};
  try {
    const reader=new ReadOnlyWbClient(settings,simulator.token,options);const writer=new WbStockWriter(settings,simulator.token,options);
    await reader.readWarehouses(new AbortController().signal);await reader.readCatalog(new AbortController().signal);
    for(const observation of stocks.observations)simulator.seed(1,observation.chrtId,observation.amount);
    const id=catalog.sizes[0]?.chrtId;if(id===undefined)throw new AppError('invalid_contract_fixture');
    const first=await writer.writeBatch({warehouseId:1,stocks:[{chrtId:id,amount:7}]},new AbortController().signal);
    simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',ignoreWrite:true});
    const noop=await writer.writeBatch({warehouseId:1,stocks:[{chrtId:id,amount:8}]},new AbortController().signal);
    simulator.enqueue({method:'PUT',path:'/api/v3/stocks/1',apply:true,drop:true});
    const lost=await writer.writeBatch({warehouseId:1,stocks:[{chrtId:id,amount:9}]},new AbortController().signal);
    if(first.delivery!=='accepted'||first.verification!=='matched'||noop.verification!=='mismatch'||lost.delivery!=='unknown'||lost.verification!=='matched')throw new AppError('offline_contract_failed');
    return {status:'ok',mode:'offline',evidence:'local_http_simulator_synthetic_token',warehouses:warehouses.length,sizes:catalog.sizes.length,
      barcodes:new Set(catalog.sizes.flatMap(s=>s.barcodes)).size,stock_pairs:stocks.observations.length,duplicate_observations:stocks.duplicates,
      put:first.delivery,no_op:noop.verification,lost_response:lost.delivery,lost_response_observation:lost.verification};
  } finally {await simulator.close();}
}
async function main(): Promise<number> {
  const args = parseArgs({ options: { offline: { type: 'boolean' }, online: { type: 'boolean' }, 'env-file': { type: 'string' } } });
  if (args.values.offline && args.values.online) throw new AppError('conflicting_modes');
  if (!args.values.online) { writeJson(await checkOffline()); return 0; }
  const settings = loadSettings({ sourceRequired: false, online: true, ...(args.values['env-file'] ? { envFile: args.values['env-file'] } : {}) });
  if (settings.warehouseId === null) throw new AppError('warehouse_id_required_for_online_probe');
  if (!checkPrivateAccess(settings.tokenFile).ok) throw new AppError('credential_permissions_invalid');
  const client = new ReadOnlyWbClient(settings, loadToken(settings.tokenFile)); const signal = new AbortController().signal;
  const warehouses = await client.readWarehouses(signal);
  if (!warehouses.some(w=>w.id===settings.warehouseId)) throw new AppError('configured_warehouse_not_found');
  const page = validateCatalogPage(await client.request('POST', 'content', '/content/v2/get/cards/list', { settings: { cursor: { limit: 100 }, filter: { withPhoto: -1 } } }, signal));
  const ids = [...new Set(page.sizes.map(s => s.chrtId))].slice(0, 1000);
  const stocks = await client.readStocks(settings.warehouseId, ids, signal);
  writeJson({ status: 'ok', mode: 'online_read_only', evidence: 'first_catalog_page_sample', warehouses: warehouses.length,
    requested_sizes: ids.length, observed_pairs: stocks.length, not_returned: ids.length - stocks.length }); return 0;
}
if (import.meta.main) void main().then(code => { process.exitCode = code; }).catch(error => { writeJson({ status: 'error', code: errorCode(error) }); process.exitCode = 1; });
