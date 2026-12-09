import Database from 'better-sqlite3';
import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createHash } from 'node:crypto';
import { AppError } from '../../domain/model.js';

export const MIGRATIONS = fileURLToPath(new URL('./migrations/', import.meta.url));
export function migrate(db: Database.Database, directory = MIGRATIONS): void {
  db.exec('CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL, applied_at TEXT NOT NULL) STRICT');
  const files = readdirSync(directory).filter(n => /^[0-9]+_[a-z0-9_]+\.sql$/.test(n)).sort();
  const known = new Set<number>();
  const applied = db.prepare<[], { version: number; name: string; checksum: string }>('SELECT version,name,checksum FROM schema_migrations ORDER BY version').all();
  for (const file of files) {
    const version = Number(file.split('_')[0]);
    if (known.has(version)) throw new AppError('duplicate_migration_version');
    known.add(version);
    const sql = readFileSync(join(directory, file), 'utf8');
    const checksum = createHash('sha256').update(sql).digest('hex');
    const previous = applied.find(row => row.version === version);
    if (previous) { if (previous.name !== file || previous.checksum !== checksum) throw new AppError('migration_checksum_mismatch'); continue; }
    if (applied.some(row => row.version > version)) throw new AppError('migration_order_mismatch');
    try {
      db.transaction(() => {
        db.exec(sql);
        db.prepare('INSERT INTO schema_migrations VALUES (?,?,?,?)').run(version, file, checksum, new Date().toISOString());
      }).immediate();
    } catch { throw new AppError('migration_failed'); }
  }
  if (applied.some(row => !known.has(row.version))) throw new AppError('unknown_database_version');
}
