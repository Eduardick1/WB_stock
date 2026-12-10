ALTER TABLE sync_scopes ADD COLUMN plan_run_id TEXT REFERENCES sync_runs(id);
ALTER TABLE sync_positions ADD COLUMN origin_json TEXT;
ALTER TABLE sync_positions ADD COLUMN origin_version INTEGER;
ALTER TABLE sync_positions ADD COLUMN zero_pending_since INTEGER;
ALTER TABLE sync_attempts ADD COLUMN run_id TEXT REFERENCES sync_runs(id);
ALTER TABLE sync_attempts ADD COLUMN origins TEXT;
ALTER TABLE sync_attempts ADD COLUMN origin_version INTEGER;
ALTER TABLE sync_attempts ADD COLUMN verification TEXT CHECK(verification IN ('matched','mismatch','missing','superseded','unavailable'));
ALTER TABLE sync_attempts ADD COLUMN match_kind TEXT CHECK(match_kind IN ('confirmed_change','matched','unknown_match'));
CREATE TABLE sync_position_origins (
  position_id INTEGER NOT NULL REFERENCES sync_positions(id), barcode TEXT NOT NULL, source_line INTEGER NOT NULL,
  PRIMARY KEY(position_id,barcode,source_line)
) STRICT;
CREATE INDEX manager_barcode ON sync_position_origins(barcode,position_id);
CREATE INDEX manager_attempt_run ON sync_attempts(run_id,position_id,verification,match_kind);
CREATE INDEX manager_attempt_goal ON sync_attempts(position_id,revision,source_version,amount,sent_at);
CREATE INDEX manager_issues_barcode ON run_issues(run_id,json_extract(issue,'$.barcode'));
CREATE INDEX manager_issue_key ON run_issues(run_id,json_extract(issue,'$.stage'),json_extract(issue,'$.chrtId'),json_extract(issue,'$.code'),json_extract(issue,'$.barcode'),json_extract(issue,'$.line'));
CREATE INDEX manager_runs_scope ON sync_runs(json_extract(report,'$.scope.account'),json_extract(report,'$.scope.warehouse'),json_extract(report,'$.mode'),coalesce(json_extract(report,'$.kind'),'sync'),started_at DESC);
CREATE INDEX manager_zero_age ON sync_positions(account,warehouse,zero_pending_since) WHERE amount=0 AND state<>'confirmed';
CREATE TRIGGER manager_zero_insert AFTER INSERT ON sync_positions WHEN NEW.amount=0 AND NEW.state<>'confirmed' BEGIN
  UPDATE sync_positions SET zero_pending_since=NEW.queued_at WHERE id=NEW.id;
END;
CREATE TRIGGER manager_zero_update AFTER UPDATE OF amount,state ON sync_positions BEGIN
  UPDATE sync_positions SET zero_pending_since=CASE
    WHEN NEW.amount<>0 OR NEW.state='confirmed' THEN NULL
    WHEN OLD.amount=0 AND OLD.state<>'confirmed' THEN OLD.zero_pending_since
    ELSE NEW.queued_at END WHERE id=NEW.id;
END;
