CREATE TABLE source_imports (
  run_id TEXT PRIMARY KEY REFERENCES sync_runs(id),
  outcome TEXT NOT NULL CHECK(outcome IN ('reading','staging','published','preview','unchanged','rejected','interrupted')),
  source_info TEXT,
  content_hash TEXT,
  entries_import_id TEXT REFERENCES source_imports(run_id),
  audit_summary TEXT,
  error_code TEXT
) STRICT;
CREATE INDEX import_content ON source_imports(content_hash, outcome);
CREATE TABLE import_entries (
  import_id TEXT NOT NULL REFERENCES source_imports(run_id) ON DELETE CASCADE,
  barcode TEXT NOT NULL,
  amount INTEGER NOT NULL CHECK(amount >= 0),
  source_lines TEXT NOT NULL,
  PRIMARY KEY(import_id, barcode)
) STRICT;
CREATE TABLE source_versions (
  version INTEGER PRIMARY KEY CHECK(version > 0),
  import_id TEXT NOT NULL UNIQUE REFERENCES source_imports(run_id),
  manifest TEXT NOT NULL
) STRICT;
CREATE TABLE active_source (
  singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
  import_id TEXT NOT NULL REFERENCES source_imports(run_id)
) STRICT;
