import Database from 'better-sqlite3';
import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { randomUUID } from 'node:crypto';
import { AppError } from '../../domain/model.js';

/** Kernel-managed SQLite lock, held independently of short data transactions. */
export function acquireOwnership(path: string): () => void {
  mkdirSync(dirname(path), { recursive: true });
  let db: Database.Database | undefined;
  try {
    db = new Database(path + '.owner.sqlite3', { timeout: 0 });
    db.exec('BEGIN EXCLUSIVE');
    db.exec('CREATE TABLE IF NOT EXISTS owner (pid INTEGER, id TEXT, acquired_at TEXT)');
    db.prepare('DELETE FROM owner').run();
    db.prepare('INSERT INTO owner VALUES (?,?,?)').run(process.pid, randomUUID(), new Date().toISOString());
  } catch {
    db?.close(); throw new AppError('state_in_use_or_unavailable');
  }
  let released = false;
  return () => { if (!released) { released = true; try { db.exec('COMMIT'); } finally { db.close(); } } };
}
