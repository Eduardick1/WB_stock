CREATE TABLE sync_identity (singleton INTEGER PRIMARY KEY CHECK(singleton=1), account TEXT NOT NULL) STRICT;
CREATE TABLE sync_accounts (
  account TEXT PRIMARY KEY, paused INTEGER NOT NULL DEFAULT 0,
  cooldown_until INTEGER NOT NULL DEFAULT 0, error TEXT
) STRICT;
CREATE TABLE sync_scopes (
  account TEXT NOT NULL REFERENCES sync_accounts(account), warehouse INTEGER NOT NULL,
  source_version INTEGER NOT NULL, source_time TEXT NOT NULL, import_id TEXT NOT NULL,
  mode TEXT NOT NULL CHECK(mode IN ('fresh','stale')), PRIMARY KEY(account,warehouse)
) STRICT;
CREATE TABLE sync_positions (
  id INTEGER PRIMARY KEY, account TEXT NOT NULL REFERENCES sync_accounts(account), warehouse INTEGER NOT NULL, chrt_id INTEGER NOT NULL,
  amount INTEGER NOT NULL CHECK(amount BETWEEN 0 AND 100000), revision INTEGER NOT NULL,
  source_version INTEGER NOT NULL, source_time TEXT NOT NULL, cause TEXT NOT NULL CHECK(cause IN ('source','stale_zero')),
  state TEXT NOT NULL CHECK(state IN ('ready','verify','confirmed','wait_source','data_error','exhausted')),
  confirmed_amount INTEGER, confirmed_revision INTEGER, confirmed_source_version INTEGER, confirmed_at INTEGER,
  observed_amount INTEGER, observed_at INTEGER, last_attempt TEXT, active_attempt TEXT,
  risk INTEGER NOT NULL DEFAULT 0, hold_at INTEGER, writes INTEGER NOT NULL DEFAULT 0, probes INTEGER NOT NULL DEFAULT 0,
  next_at INTEGER NOT NULL DEFAULT 0, queued_at INTEGER NOT NULL, error TEXT,
  UNIQUE(account,warehouse,chrt_id)
) STRICT;
CREATE INDEX sync_due ON sync_positions(account,warehouse,state,next_at,active_attempt,queued_at);
CREATE TABLE sync_attempts (
  id TEXT PRIMARY KEY, position_id INTEGER NOT NULL REFERENCES sync_positions(id), revision INTEGER NOT NULL,
  source_version INTEGER NOT NULL, amount INTEGER NOT NULL, operation TEXT NOT NULL CHECK(operation IN ('put','read')),
  started_at INTEGER NOT NULL, sent_at INTEGER, finished_at INTEGER, delivery TEXT, observed INTEGER,
  resolved INTEGER NOT NULL DEFAULT 0, error TEXT
) STRICT;
CREATE INDEX sync_attempts_unknown ON sync_attempts(position_id,delivery,resolved);
CREATE TABLE sync_actions (
  id INTEGER PRIMARY KEY, account TEXT NOT NULL, warehouse INTEGER NOT NULL,
  chrt_id INTEGER, action TEXT NOT NULL, at INTEGER NOT NULL
) STRICT;
