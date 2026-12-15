ALTER TABLE import_manifest ADD COLUMN scan_owner uuid;
ALTER TABLE import_manifest ADD COLUMN scan_lease_until timestamptz;
