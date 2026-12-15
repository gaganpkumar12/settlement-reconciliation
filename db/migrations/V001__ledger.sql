CREATE TABLE cell_state (
    cell_id text PRIMARY KEY, writes_enabled boolean NOT NULL DEFAULT true, epoch bigint NOT NULL DEFAULT 1
);
INSERT INTO cell_state(cell_id) VALUES ('demo');

CREATE TABLE account (
    cell_id text REFERENCES cell_state, code text, currency text CHECK (currency = 'USD'),
    PRIMARY KEY (cell_id, code, currency)
);
INSERT INTO account SELECT 'demo', code, 'USD'
FROM unnest(ARRAY['PROCESSOR_RECEIVABLE','MERCHANT_PAYABLE','PAYOUT_IN_TRANSIT',
    'BANK_CASH','UNAPPLIED_BANK_RECEIPT']) AS code;

CREATE TABLE journal (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cell_id text NOT NULL REFERENCES cell_state,
    economic_effect_key text NOT NULL,
    currency text NOT NULL CHECK (currency = 'USD'),
    reversal_of_journal_id bigint UNIQUE REFERENCES journal(id),
    actor text, reason text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    writer_xid xid8 NOT NULL DEFAULT pg_current_xact_id(),
    UNIQUE (cell_id, economic_effect_key), UNIQUE (id, cell_id, currency),
    CHECK (reversal_of_journal_id IS NULL OR (nullif(btrim(actor),'') IS NOT NULL
        AND nullif(btrim(reason),'') IS NOT NULL))
);
CREATE TABLE journal_line (
    journal_id bigint, cell_id text, currency text, account_code text,
    signed_cents bigint NOT NULL CHECK (signed_cents BETWEEN -9000000000000 AND 9000000000000 AND signed_cents <> 0),
    PRIMARY KEY (journal_id, account_code),
    FOREIGN KEY (journal_id, cell_id, currency) REFERENCES journal(id, cell_id, currency),
    FOREIGN KEY (cell_id, account_code, currency) REFERENCES account(cell_id, code, currency)
);

CREATE FUNCTION immutable_financial_record() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Financial history is append-only' USING ERRCODE = '55000';
END;
$$;
CREATE TRIGGER journal_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON journal
FOR EACH STATEMENT EXECUTE FUNCTION immutable_financial_record();
CREATE TRIGGER journal_line_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON journal_line
FOR EACH STATEMENT EXECUTE FUNCTION immutable_financial_record();
CREATE FUNCTION set_journal_writer() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.writer_xid := pg_current_xact_id();
    RETURN NEW;
END;
$$;
CREATE TRIGGER journal_writer BEFORE INSERT ON journal FOR EACH ROW EXECUTE FUNCTION set_journal_writer();
CREATE FUNCTION line_requires_open_journal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM journal WHERE id = NEW.journal_id AND writer_xid = pg_current_xact_id()) THEN
        RAISE EXCEPTION 'Lines can only be inserted in the journal creation transaction' USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER journal_line_open BEFORE INSERT ON journal_line FOR EACH ROW EXECUTE FUNCTION line_requires_open_journal();

CREATE FUNCTION validate_journal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT (SELECT count(*) >= 2 AND coalesce(sum(signed_cents), 0) = 0
            FROM journal_line WHERE journal_id = NEW.id) THEN
        RAISE EXCEPTION 'Journal % must have at least two lines and balance', NEW.id USING ERRCODE = '23514';
    END IF;
    IF NEW.reversal_of_journal_id IS NOT NULL AND (
        NOT EXISTS (SELECT 1 FROM journal j WHERE j.id = NEW.reversal_of_journal_id AND j.cell_id = NEW.cell_id
            AND j.currency = NEW.currency AND j.id <> NEW.id AND j.reversal_of_journal_id IS NULL)
        OR EXISTS (
            SELECT account_code, signed_cents FROM journal_line WHERE journal_id = NEW.id
            EXCEPT SELECT account_code, -signed_cents FROM journal_line WHERE journal_id = NEW.reversal_of_journal_id
        )
        OR (SELECT count(*) FROM journal_line WHERE journal_id = NEW.id) <>
           (SELECT count(*) FROM journal_line WHERE journal_id = NEW.reversal_of_journal_id)
    ) THEN
        RAISE EXCEPTION 'Journal % must exactly reverse its original', NEW.id USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER journal_balanced AFTER INSERT ON journal
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION validate_journal();
