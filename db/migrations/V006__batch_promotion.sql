CREATE INDEX pending_child ON pending_dependency(cell_id, child_id);
CREATE INDEX outbox_kafka_committed ON outbox(cell_id, created_at, id) WHERE destination='KAFKA';
CREATE INDEX evidence_by_source ON source_delivery(source_record_id,evidence_id);

CREATE FUNCTION cell_write_gate(p_cell text) RETURNS boolean
LANGUAGE sql SECURITY DEFINER SET search_path=public,pg_temp AS $$
    SELECT coalesce((SELECT writes_enabled FROM cell_state WHERE cell_id=p_cell FOR SHARE),false);
$$;
REVOKE ALL ON FUNCTION cell_write_gate(text) FROM PUBLIC;

-- Reuse the same payment rules for synchronous intake and streamed import promotion.
CREATE FUNCTION recognize_payment(p_cell text, p_kind text, p_receipt bigint, p_id text, p_merchant text,
    p_payout text, p_cents bigint, p_effect text)
RETURNS TABLE(outcome text, family_id text, related_receipt bigint, recheck boolean, aged boolean)
LANGUAGE plpgsql AS $$
DECLARE
    current_payment payment%ROWTYPE;
    changed integer;
    woke_aged boolean;
BEGIN
    IF p_kind = 'CAPTURE' THEN
        INSERT INTO payment(cell_id,id,merchant,payout_id,receipt_id,captured)
        VALUES(p_cell,p_id,p_merchant,p_payout,p_receipt,p_cents)
        ON CONFLICT(cell_id,id) DO NOTHING;
        GET DIAGNOSTICS changed = ROW_COUNT;
        IF changed = 0 THEN
            RETURN QUERY SELECT 'PAYMENT_ID_CONFLICT'::text,NULL::text,
                (SELECT receipt_id FROM payment WHERE cell_id=p_cell AND id=p_id),false,false;
            RETURN;
        END IF;
        PERFORM post_journal(p_cell,p_effect,ARRAY['PROCESSOR_RECEIVABLE','MERCHANT_PAYABLE'],
            ARRAY[p_cents,-p_cents],NULL,NULL,NULL);
    ELSIF p_kind = 'REFUND' THEN
        SELECT * INTO current_payment FROM payment WHERE cell_id=p_cell AND id=p_id FOR UPDATE;
        IF NOT FOUND THEN
            RETURN QUERY SELECT 'WAIT'::text,NULL::text,NULL::bigint,false,false;
            RETURN;
        END IF;
        IF current_payment.merchant <> p_merchant OR (p_payout IS NOT NULL AND p_payout IS DISTINCT FROM current_payment.payout_id) THEN
            RETURN QUERY SELECT 'OWNERSHIP_MISMATCH'::text,NULL::text,current_payment.receipt_id,false,false;
            RETURN;
        END IF;
        UPDATE payment SET refunded=refunded+p_cents,version=version+1
        WHERE cell_id=p_cell AND id=p_id AND refunded+p_cents<=captured;
        IF NOT FOUND THEN
            RETURN QUERY SELECT 'REFUND_LIMIT'::text,NULL::text,current_payment.receipt_id,false,false;
            RETURN;
        END IF;
        INSERT INTO refund(receipt_id,cell_id,payment_id,cents) VALUES(p_receipt,p_cell,p_id,p_cents);
        PERFORM post_journal(p_cell,p_effect,ARRAY['MERCHANT_PAYABLE','PROCESSOR_RECEIVABLE'],
            ARRAY[p_cents,-p_cents],NULL,NULL,NULL);
        p_payout:=current_payment.payout_id;
    ELSE
        RAISE EXCEPTION 'Unexpected payment effect' USING ERRCODE='23514';
    END IF;
    WITH removed AS (
        DELETE FROM pending_dependency WHERE cell_id=p_cell AND child_id=p_receipt RETURNING pending_dependency.aged
    )
    SELECT coalesce(bool_or(removed.aged),false) INTO woke_aged FROM removed;
    UPDATE source_record SET state='ADMITTED' WHERE cell_id=p_cell AND id=p_receipt;
    RETURN QUERY SELECT 'ADMITTED'::text,p_payout,NULL::bigint,
        EXISTS(SELECT 1 FROM pending_dependency WHERE cell_id=p_cell AND
            ((required_type='PAYMENT_SOURCE' AND required_id=(SELECT source_id FROM source_record WHERE id=p_receipt)) OR
            (p_kind='CAPTURE' AND required_type='PAYMENT' AND required_id=p_id))),woke_aged;
END;
$$;
REVOKE ALL ON FUNCTION recognize_payment(text,text,bigint,text,text,text,bigint,text) FROM PUBLIC;
