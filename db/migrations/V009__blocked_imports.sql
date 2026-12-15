ALTER TABLE import_manifest DROP CONSTRAINT import_manifest_status_check;
ALTER TABLE import_manifest ADD CONSTRAINT import_manifest_status_check
    CHECK (status IN ('QUEUED','RUNNING','COMPLETE','INVALID_OBJECT','BLOCKED'));
ALTER TABLE import_manifest ADD COLUMN resume_generation bigint NOT NULL DEFAULT 0;
