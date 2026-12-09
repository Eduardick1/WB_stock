import { AppError, isId, isRecord } from './model.js';
import type { StockBatch, Target } from './model.js';

export function validateStockBatch(batch: StockBatch): void {
  if (!isRecord(batch) || Object.keys(batch).length !== 2 || Object.keys(batch).some(k => !['warehouseId','stocks'].includes(k)) || !isId(batch.warehouseId)
      || !Array.isArray(batch.stocks) || batch.stocks.length < 1 || batch.stocks.length > 1000) throw new AppError('invalid_stock_write_batch');
  const ids = new Set<number>();
  for (const entry of batch.stocks) {
    if (!isRecord(entry) || Object.keys(entry).length !== 2 || Object.keys(entry).some(k => !['chrtId','amount'].includes(k)) || !isId(entry.chrtId)
        || typeof entry.amount !== 'number' || !Number.isSafeInteger(entry.amount) || entry.amount < 0 || entry.amount > 100000 || ids.has(entry.chrtId)) throw new AppError('invalid_stock_write_batch');
    ids.add(entry.chrtId);
  }
}
export function stockBatches(targets: readonly Target[], warehouseId: number, limit = 1000): StockBatch[] {
  if (!isId(warehouseId) || !Number.isInteger(limit) || limit < 1 || limit > 1000) throw new AppError('invalid_stock_write_batch');
  const batches: StockBatch[] = []; const seen = new Set<number>();
  for (const target of targets) {
    if (target.warehouseId !== warehouseId || seen.has(target.chrtId)) throw new AppError('stock_batch_scope_mismatch');
    seen.add(target.chrtId);
    let batch = batches.at(-1);
    if (!batch || batch.stocks.length === limit) { batch = { warehouseId, stocks: [] }; batches.push(batch); }
    batch.stocks.push({ chrtId: target.chrtId, amount: target.amount });
  }
  for (const batch of batches) validateStockBatch(batch);
  return batches;
}
