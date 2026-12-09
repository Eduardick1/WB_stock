import { open } from 'node:fs/promises';
import { AppError, isRecord } from '../domain/model.js';
import type { SourceManifest } from '../domain/model.js';

export async function readManifest(path: string, signal: AbortSignal): Promise<{ text: string; manifest: SourceManifest }> {
  const handle = await open(path, 'r').catch(() => { throw new AppError('source_not_ready'); });
  let text: string;
  try {
    const buffer = Buffer.alloc(16385);
    let total = 0;
    while (total < buffer.length) {
      signal.throwIfAborted();
      const { bytesRead } = await handle.read(buffer, total, buffer.length - total, total);
      if (bytesRead === 0) break;
      total += bytesRead;
    }
    if (total > 16384) throw new AppError('source_manifest_invalid');
    try { text = new TextDecoder('utf-8', { fatal: true }).decode(buffer.subarray(0, total)); }
    catch { throw new AppError('source_manifest_invalid'); }
  } catch (error) {
    throw error instanceof AppError ? error : new AppError('source_not_ready');
  } finally { await handle.close(); }
  let value: unknown;
  try { value = JSON.parse(text); } catch { throw new AppError('source_manifest_invalid'); }
  if (isRecord(value) && typeof value['kind'] === 'string' && value['kind'] !== 'full') throw new AppError('source_kind_unsupported');
  const natural = (v: unknown): v is number => typeof v === 'number' && Number.isSafeInteger(v) && v >= 0;
  if (!isRecord(value) || value['schemaVersion'] !== 1 || value['kind'] !== 'full'
      || !natural(value['version']) || value['version'] === 0 || !natural(value['bytes']) || !natural(value['rows'])
      || typeof value['generatedAt'] !== 'string' || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/.test(value['generatedAt']) || !Number.isFinite(Date.parse(value['generatedAt']))
      || new Date(value['generatedAt']).toISOString() !== value['generatedAt']
      || typeof value['sha256'] !== 'string' || !/^[a-f0-9]{64}$/.test(value['sha256'])) throw new AppError('source_manifest_invalid');
  return { text, manifest: { schemaVersion: 1, kind: 'full', version: value['version'], generatedAt: value['generatedAt'], sha256: value['sha256'], bytes: value['bytes'], rows: value['rows'] } };
}
