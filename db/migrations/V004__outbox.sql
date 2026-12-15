CREATE TABLE outbox (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    cell_id text NOT NULL REFERENCES cell_state,
    destination text NOT NULL CHECK (destination IN ('KAFKA','REVIEW')),
    kind text NOT NULL CHECK (kind IN ('JOURNAL','EXPLANATION','REVIEW_CASE')),
    aggregate_id text NOT NULL, version bigint NOT NULL CHECK (version > 0),
    payload jsonb NOT NULL, journal_id bigint UNIQUE REFERENCES journal,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    generation bigint NOT NULL DEFAULT 0, lease_owner text, lease_until timestamptz,
    published_at timestamptz, broker_receipt text, last_error text,
    CHECK ((kind = 'JOURNAL') = (journal_id IS NOT NULL)),
    CHECK ((kind = 'REVIEW_CASE') = (destination = 'REVIEW'))
);
CREATE INDEX outbox_ready ON outbox(cell_id, destination, due_at, id) WHERE published_at IS NULL;
CREATE TRIGGER outbox_no_delete BEFORE DELETE OR TRUNCATE ON outbox
FOR EACH STATEMENT EXECUTE FUNCTION immutable_financial_record();

CREATE FUNCTION validate_journal_dispatch() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM outbox WHERE journal_id = NEW.id AND cell_id = NEW.cell_id) THEN
        RAISE EXCEPTION 'Journal % must have an outbox event', NEW.id USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER journal_dispatch AFTER INSERT ON journal
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION validate_journal_dispatch();

CREATE FUNCTION post_journal(p_cell text, p_key text, p_accounts text[], p_cents bigint[],
    p_reversal bigint, p_actor text, p_reason text)
RETURNS TABLE (journal_id bigint, replay boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$
DECLARE
    new_id bigint;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM cell_state WHERE cell_id = p_cell AND writes_enabled FOR SHARE) THEN
        RAISE EXCEPTION 'Cell is fenced' USING ERRCODE = '55000';
    END IF;
    IF cardinality(p_accounts) IS DISTINCT FROM cardinality(p_cents) THEN
        RAISE EXCEPTION 'Posting account and amount arrays differ' USING ERRCODE = '23514';
    END IF;
    INSERT INTO journal(cell_id, economic_effect_key, currency, reversal_of_journal_id, actor, reason)
    VALUES(p_cell,p_key,'USD',p_reversal,p_actor,p_reason)
    ON CONFLICT(cell_id,economic_effect_key) DO NOTHING RETURNING id INTO new_id;
    IF new_id IS NULL THEN
        SELECT id INTO STRICT new_id FROM journal
        WHERE cell_id = p_cell AND economic_effect_key = p_key AND reversal_of_journal_id IS NOT DISTINCT FROM p_reversal;
        IF EXISTS (
            (SELECT account_code, signed_cents FROM journal_line WHERE journal_line.journal_id = new_id
             EXCEPT SELECT * FROM unnest(p_accounts,p_cents))
            UNION ALL
            (SELECT * FROM unnest(p_accounts,p_cents)
             EXCEPT SELECT account_code, signed_cents FROM journal_line WHERE journal_line.journal_id = new_id)
        ) THEN
            RAISE EXCEPTION 'Economic effect conflicts with an earlier posting' USING ERRCODE = '23505';
        END IF;
        RETURN QUERY SELECT new_id,true;
        RETURN;
    END IF;
    INSERT INTO journal_line(journal_id,cell_id,currency,account_code,signed_cents)
    SELECT new_id,p_cell,'USD',code,amount FROM unnest(p_accounts,p_cents) AS entries(code,amount);
    INSERT INTO outbox(cell_id,destination,kind,aggregate_id,version,payload,journal_id)
    VALUES(p_cell,'KAFKA','JOURNAL',p_key,1,
        jsonb_build_object('journal_id',new_id,'economic_effect_key',p_key),new_id);
    RETURN QUERY SELECT new_id,false;
END;
$$;
REVOKE ALL ON FUNCTION post_journal(text,text,text[],bigint[],bigint,text,text) FROM PUBLIC;
