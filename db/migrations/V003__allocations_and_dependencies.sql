CREATE TABLE allocation (
    cell_id text NOT NULL, id text NOT NULL, PRIMARY KEY(cell_id,id),
    bank_id text NOT NULL, leg_id text NOT NULL,
    cents bigint NOT NULL CHECK (cents BETWEEN 1 AND 9000000000000),
    journal_id bigint NOT NULL UNIQUE REFERENCES journal,
    reversal_of text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(cell_id, reversal_of),
    FOREIGN KEY (cell_id, bank_id) REFERENCES bank_deposit(cell_id,id),
    FOREIGN KEY (cell_id, leg_id) REFERENCES payout_leg(cell_id,id),
    FOREIGN KEY (cell_id, reversal_of) REFERENCES allocation(cell_id,id)
);
CREATE INDEX allocation_leg ON allocation(cell_id, leg_id, bank_id);
CREATE INDEX allocation_bank ON allocation(cell_id, bank_id, id);
CREATE TRIGGER allocation_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON allocation
FOR EACH STATEMENT EXECUTE FUNCTION immutable_financial_record();
CREATE TABLE pending_dependency (
    cell_id text NOT NULL REFERENCES cell_state,
    required_type text NOT NULL, required_id text NOT NULL,
    child_id bigint NOT NULL REFERENCES source_record,
    expires_at timestamptz NOT NULL, aged boolean NOT NULL DEFAULT false,
    PRIMARY KEY(cell_id,required_type,required_id,child_id)
);
CREATE INDEX pending_due ON pending_dependency(cell_id,expires_at) WHERE NOT aged;
ALTER TABLE bank_deposit ADD COLUMN reversed boolean NOT NULL DEFAULT false;
