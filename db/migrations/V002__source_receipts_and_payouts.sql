CREATE TABLE import_manifest (
    id uuid PRIMARY KEY,
    cell_id text NOT NULL REFERENCES cell_state,
    request_key text NOT NULL,
    authority text NOT NULL CHECK (authority IN ('PAYMENT','PROCESSOR','BANK','SIMULATOR')),
    bucket text NOT NULL, object_key text NOT NULL, object_version text NOT NULL,
    raw_sha char(64) NOT NULL, byte_length bigint NOT NULL CHECK (byte_length >= 0),
    status text NOT NULL DEFAULT 'QUEUED' CHECK (status IN ('QUEUED','RUNNING','COMPLETE','INVALID_OBJECT')),
    cursor_row bigint NOT NULL DEFAULT 0,
    accepted_rows bigint NOT NULL DEFAULT 0, duplicate_rows bigint NOT NULL DEFAULT 0,
    conflict_rows bigint NOT NULL DEFAULT 0, invalid_rows bigint NOT NULL DEFAULT 0,
    failure text, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(cell_id, request_key)
);
CREATE INDEX manifest_ready ON import_manifest(created_at, id) WHERE status IN ('QUEUED','RUNNING');

CREATE TABLE evidence (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    manifest_id uuid NOT NULL REFERENCES import_manifest,
    row_number bigint NOT NULL CHECK (row_number > 0),
    raw_sha char(64) NOT NULL,
    UNIQUE (manifest_id, row_number)
);
CREATE TABLE rejected_row (
    evidence_id bigint PRIMARY KEY REFERENCES evidence,
    reason text NOT NULL
);
CREATE TABLE source_record (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cell_id text NOT NULL REFERENCES cell_state,
    namespace text NOT NULL,
    source_id text NOT NULL,
    canonical_sha char(64) NOT NULL,
    canonical jsonb NOT NULL,
    evidence_id bigint NOT NULL REFERENCES evidence,
    payout_id text,
    related_payment text,
    arrived_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    state text NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING','REVIEW','ADMITTED','SUPERSEDED')),
    UNIQUE(cell_id, namespace, source_id)
);
CREATE INDEX source_payout ON source_record(cell_id, payout_id, id) WHERE payout_id IS NOT NULL;
CREATE INDEX source_payment ON source_record(cell_id, related_payment, id) WHERE related_payment IS NOT NULL;
CREATE TABLE source_delivery (
    evidence_id bigint PRIMARY KEY REFERENCES evidence,
    source_record_id bigint NOT NULL REFERENCES source_record,
    disposition text NOT NULL CHECK (disposition IN ('ADMITTED','DUPLICATE','CONFLICT'))
);

CREATE TABLE payment (
    cell_id text REFERENCES cell_state, id text, PRIMARY KEY(cell_id, id),
    merchant text NOT NULL, payout_id text, receipt_id bigint NOT NULL REFERENCES source_record,
    captured bigint NOT NULL CHECK (captured BETWEEN 1 AND 9000000000000),
    refunded bigint NOT NULL DEFAULT 0 CHECK (refunded >= 0 AND refunded <= captured),
    version bigint NOT NULL DEFAULT 1
);
CREATE INDEX payment_payout ON payment(cell_id, payout_id, id) WHERE payout_id IS NOT NULL;
CREATE TABLE refund (
    receipt_id bigint PRIMARY KEY REFERENCES source_record,
    cell_id text NOT NULL, payment_id text NOT NULL,
    cents bigint NOT NULL CHECK (cents BETWEEN 1 AND 9000000000000),
    FOREIGN KEY (cell_id, payment_id) REFERENCES payment(cell_id, id)
);
CREATE TABLE payout (
    cell_id text REFERENCES cell_state, id text, PRIMARY KEY(cell_id, id),
    merchant text NOT NULL, expected bigint NOT NULL CHECK (expected BETWEEN 1 AND 9000000000000),
    leg_total bigint NOT NULL DEFAULT 0 CHECK (leg_total >= 0 AND leg_total <= expected),
    version bigint NOT NULL DEFAULT 1
);
CREATE TABLE payout_leg (
    cell_id text, id text, PRIMARY KEY(cell_id, id),
    payout_id text NOT NULL, merchant text NOT NULL, destination text NOT NULL,
    expected bigint NOT NULL CHECK (expected BETWEEN 1 AND 9000000000000),
    allocated bigint NOT NULL DEFAULT 0 CHECK (allocated >= 0 AND allocated <= expected),
    event_at timestamptz NOT NULL, receipt_id bigint NOT NULL REFERENCES source_record,
    FOREIGN KEY (cell_id, payout_id) REFERENCES payout(cell_id, id)
);
CREATE INDEX leg_payout ON payout_leg(cell_id, payout_id, id);
CREATE INDEX leg_candidates ON payout_leg(cell_id, merchant, destination, event_at, id);
CREATE TABLE bank_deposit (
    cell_id text REFERENCES cell_state, id text, PRIMARY KEY(cell_id,id),
    merchant text NOT NULL, destination text NOT NULL, leg_ref text,
    observed bigint NOT NULL CHECK (observed BETWEEN 1 AND 9000000000000),
    allocated bigint NOT NULL DEFAULT 0 CHECK (allocated >= 0 AND allocated <= observed),
    event_at timestamptz NOT NULL, receipt_id bigint NOT NULL REFERENCES source_record
);
CREATE INDEX bank_receipt ON bank_deposit(receipt_id);

CREATE TABLE parked_delivery (
    evidence_id bigint PRIMARY KEY REFERENCES evidence,
    merchant text NOT NULL, expected_cell text,
    reason text NOT NULL CHECK (reason IN ('OWNER_UNKNOWN','WRONG_OWNER')),
    routed_at timestamptz
);
ALTER TABLE import_manifest ADD COLUMN parked_rows bigint NOT NULL DEFAULT 0;
