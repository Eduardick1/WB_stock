ALTER TABLE source_versions RENAME TO legacy_source_versions;
ALTER TABLE active_source RENAME TO legacy_active_source;
CREATE TABLE source_versions (
  account TEXT NOT NULL, warehouse INTEGER NOT NULL, version INTEGER NOT NULL,
  import_id TEXT NOT NULL UNIQUE REFERENCES source_imports(run_id), manifest TEXT NOT NULL,
  PRIMARY KEY(account,warehouse,version)
) STRICT;
CREATE TABLE active_source (
  account TEXT NOT NULL, warehouse INTEGER NOT NULL,
  import_id TEXT NOT NULL REFERENCES source_imports(run_id), PRIMARY KEY(account,warehouse)
) STRICT;
INSERT INTO source_versions
SELECT json_extract(r.report,'$.scope.account'),json_extract(r.report,'$.scope.warehouse'),v.version,v.import_id,v.manifest
FROM legacy_source_versions v JOIN sync_runs r ON r.id=v.import_id
WHERE json_type(r.report,'$.scope.account')='text' AND json_type(r.report,'$.scope.warehouse')='integer';
INSERT INTO active_source
SELECT v.account,v.warehouse,v.import_id FROM legacy_active_source a JOIN source_versions v ON v.import_id=a.import_id;

ALTER TABLE sync_positions ADD COLUMN pending_since INTEGER;
-- queued_at was overwritten by heartbeats. Old ages cannot reliably be reconstructed.
CREATE INDEX manager_pending_age ON sync_positions(account,warehouse,pending_since) WHERE state<>'confirmed';
CREATE TRIGGER queue_pending_insert AFTER INSERT ON sync_positions WHEN NEW.state<>'confirmed' BEGIN
  UPDATE sync_positions SET pending_since=NEW.queued_at WHERE id=NEW.id;
END;
CREATE TRIGGER queue_pending_update AFTER UPDATE OF state ON sync_positions BEGIN
  UPDATE sync_positions SET pending_since=CASE WHEN NEW.state='confirmed' THEN NULL
    WHEN OLD.state<>'confirmed' THEN OLD.pending_since ELSE NEW.queued_at END WHERE id=NEW.id;
END;
