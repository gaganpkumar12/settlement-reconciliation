CREATE TABLE review_case (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    cell_id text NOT NULL REFERENCES cell_state,
    case_key text NOT NULL, reason text NOT NULL, state text NOT NULL DEFAULT 'OPEN' CHECK (state IN ('OPEN','RESOLVED')),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    receipt_id bigint NOT NULL REFERENCES source_record,
    evidence_ids bigint[] NOT NULL,
    candidate_legs text[] NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(cell_id,case_key)
);
CREATE INDEX review_open ON review_case(cell_id,id) WHERE state = 'OPEN';
CREATE TABLE review_action (
    case_id uuid NOT NULL REFERENCES review_case, case_version bigint NOT NULL,
    actor text NOT NULL, action text NOT NULL, reason text NOT NULL,
    detail jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(case_id,case_version)
);
CREATE TRIGGER review_action_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON review_action
FOR EACH STATEMENT EXECUTE FUNCTION immutable_financial_record();
CREATE TABLE deposit_explanation (
    cell_id text NOT NULL, deposit_id text NOT NULL, version bigint NOT NULL,
    snapshot jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(cell_id,deposit_id,version),
    FOREIGN KEY(cell_id,deposit_id) REFERENCES bank_deposit(cell_id,id)
);
CREATE TRIGGER explanation_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON deposit_explanation
FOR EACH STATEMENT EXECUTE FUNCTION immutable_financial_record();
CREATE TABLE latest_explanation (
    cell_id text, deposit_id text, version bigint NOT NULL,
    PRIMARY KEY(cell_id,deposit_id),
    FOREIGN KEY(cell_id,deposit_id,version) REFERENCES deposit_explanation(cell_id,deposit_id,version)
);
CREATE TABLE reporting_inbox (
    namespace text, event_id uuid, PRIMARY KEY(namespace,event_id),
    topic text NOT NULL, partition_id integer NOT NULL, offset_id bigint NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE reporting_view (
    namespace text, cell_id text, deposit_id text, version bigint NOT NULL,
    snapshot jsonb NOT NULL, projected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(namespace,cell_id,deposit_id)
);
CREATE TABLE reporting_watermark (
    namespace text, topic text, partition_id integer,
    next_offset bigint NOT NULL, updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(namespace,topic,partition_id)
);
CREATE TABLE reporting_poison (
    namespace text, topic text, partition_id integer, offset_id bigint,
    original_delivery_id text NOT NULL, input_pointer text NOT NULL, payload text, reason text NOT NULL,
    failed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(namespace,topic,partition_id,offset_id)
);
CREATE TABLE local_notification (
    event_id uuid PRIMARY KEY, payload jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
