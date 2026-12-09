import { open, stat } from 'node:fs/promises';
import { Transform } from 'node:stream';
import { createHash } from 'node:crypto';
import { parse } from 'csv-parse';
import { InventoryAccumulator } from '../domain/inventory.js';
import { AppError, ImportFailure, abortIfNeeded, isRecord } from '../domain/model.js';
import type { Snapshot, SourceInfo } from '../domain/model.js';
import type { SourceReader } from '../application/ports.js';
import { issue } from '../domain/issues.js';
import { readManifest } from './source-manifest.js';

export class CsvSource implements SourceReader {
  constructor(private readonly now: () => Date = () => new Date(), private readonly io: { highWaterMark?: number; afterChunk?: () => Promise<void> } = {}) {}
  async read(path: string, signal: AbortSignal, manifestPath?: string): Promise<Snapshot> {
    abortIfNeeded(signal);
    const handle = await open(path, 'r').catch(() => { throw new AppError('source_missing'); });
    const source: SourceInfo = { manifest: null, hash: null, bytes: 0, readStartedAt: this.now().toISOString(), observedAt: this.now().toISOString(), fileModifiedAt: null };
    const hash = createHash('sha256');
    const decoder = new TextDecoder('utf-8', { fatal: true });
    const afterChunk = this.io.afterChunk;
    const decode = new Transform({ transform(chunk: Buffer, _encoding, callback) {
      try {
        source.bytes += chunk.length; hash.update(chunk); const decoded = decoder.decode(chunk, { stream: true });
        if (afterChunk) void afterChunk().then(() => callback(null, decoded), () => callback(new AppError('source_changed_during_read')));
        else callback(null, decoded);
      } catch { callback(new AppError('csv_unreadable_or_malformed')); }
    }, flush(callback) { try { callback(null, decoder.decode()); } catch { callback(new AppError('csv_unreadable_or_malformed')); } } });
    const parser = parse({ delimiter: ';', bom: true, relax_column_count: true, info: true, raw: true });
    // A signal can arrive while the manifest is being read, before iteration starts.
    parser.on('error', () => undefined);
    const input = handle.createReadStream({ autoClose: false, signal, ...(this.io.highWaterMark === undefined ? {} : { highWaterMark: this.io.highWaterMark }) });
    input.on('error', () => parser.destroy(new AppError(signal.aborted ? 'interrupted' : 'csv_unreadable_or_malformed')));
    decode.on('error', () => parser.destroy(new AppError('csv_unreadable_or_malformed')));
    const accumulator = new InventoryAccumulator(); let header = false; let nextLine = 1; let currentLine = 1;
    try {
      const before = await handle.stat(); source.fileModifiedAt = before.mtime.toISOString();
      const ready = manifestPath === undefined ? null : await readManifest(manifestPath, signal);
      source.manifest = ready?.manifest ?? null;
      input.pipe(decode).pipe(parser);
      for await (const value of parser as AsyncIterable<unknown>) {
        abortIfNeeded(signal);
        if (!isRecord(value) || !Array.isArray(value['record']) || !value['record'].every(v => typeof v === 'string') || !isRecord(value['info']) || typeof value['info']['lines'] !== 'number') throw new AppError('csv_unreadable_or_malformed');
        const fields = value['record'] as string[];
        if (typeof value['raw'] !== 'string') throw new AppError('csv_unreadable_or_malformed');
        currentLine = nextLine;
        nextLine += (value['raw'].match(/\r\n|\r|\n/g) ?? []).length;
        if (!header) {
          if (fields.length !== 2 || fields[0] !== 'баркод' || fields[1] !== 'остаток') throw new AppError('invalid_csv_header');
          header = true;
        } else accumulator.add(fields, currentLine);
      }
      if (!header) throw new AppError('invalid_csv_header');
      source.hash = hash.digest('hex');
      const after = await handle.stat(); const current = await stat(path).catch(() => { throw new AppError('source_changed_during_read'); });
      if (before.size !== after.size || before.mtimeMs !== after.mtimeMs || before.ino !== current.ino || before.mtimeMs !== current.mtimeMs || before.size !== current.size) throw new AppError('source_changed_during_read');
      const audit = accumulator.finish();
      if (ready && manifestPath !== undefined) {
        const latest = await readManifest(manifestPath, signal);
        if (latest.text !== ready.text) throw new AppError('source_not_ready');
        if (ready.manifest.sha256 !== source.hash || ready.manifest.bytes !== source.bytes || ready.manifest.rows !== audit.rows) throw new AppError('source_integrity_mismatch');
      }
      if (audit.rows === 0) throw new AppError('source_empty');
      if (ready && audit.entries.length === 0) throw new AppError('source_no_candidates');
      source.observedAt = this.now().toISOString();
      return { ...audit, ...source, hash: source.hash, fileModifiedAt: source.fileModifiedAt };
    } catch (error) {
      const code = signal.aborted ? 'interrupted' : error instanceof AppError ? error.code : 'csv_unreadable_or_malformed';
      const audit = accumulator.finish(); source.observedAt = this.now().toISOString();
      const line = code === 'invalid_csv_header' ? 1 : code === 'csv_unreadable_or_malformed' ? nextLine : undefined;
      audit.issues.push(issue(code, line === undefined ? {} : { line }));
      throw new ImportFailure(code, audit, source);
    } finally { input.destroy(); decode.destroy(); parser.destroy(); await handle.close(); }
  }
}
