CREATE TABLE sync_runs (
  id TEXT PRIMARY KEY, status TEXT NOT NULL, started_at TEXT NOT NULL, report TEXT NOT NULL
) STRICT;
CREATE INDEX sync_runs_started ON sync_runs(started_at DESC, id);
CREATE TABLE snapshots (
  hash TEXT PRIMARY KEY, bytes INTEGER NOT NULL, rows_count INTEGER NOT NULL,
  first_observed_at TEXT NOT NULL, file_modified_at TEXT NOT NULL
) STRICT;
CREATE TABLE run_issues (
  run_id TEXT NOT NULL REFERENCES sync_runs(id) ON DELETE CASCADE,
  ordinal INTEGER NOT NULL, issue TEXT NOT NULL, PRIMARY KEY(run_id, ordinal)
) STRICT;
CREATE TABLE plan_targets (
  run_id TEXT NOT NULL REFERENCES sync_runs(id) ON DELETE CASCADE,
  warehouse_id INTEGER NOT NULL, chrt_id INTEGER NOT NULL, amount INTEGER NOT NULL CHECK(amount >= 0),
  current_amount INTEGER, PRIMARY KEY(run_id, warehouse_id, chrt_id)
) STRICT;
CREATE TABLE catalog_generations (id INTEGER PRIMARY KEY, fetched_at TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 0) STRICT;
CREATE UNIQUE INDEX one_active_catalog ON catalog_generations(active) WHERE active = 1;
CREATE TABLE catalog_sizes (
  generation INTEGER NOT NULL REFERENCES catalog_generations(id) ON DELETE CASCADE,
  chrt_id INTEGER NOT NULL, PRIMARY KEY(generation, chrt_id)
) STRICT;
CREATE TABLE catalog_aliases (
  generation INTEGER NOT NULL, chrt_id INTEGER NOT NULL, barcode TEXT NOT NULL,
  PRIMARY KEY(generation, chrt_id, barcode),
  FOREIGN KEY(generation, chrt_id) REFERENCES catalog_sizes(generation, chrt_id) ON DELETE CASCADE
) STRICT;
CREATE INDEX aliases_lookup ON catalog_aliases(generation, barcode);
