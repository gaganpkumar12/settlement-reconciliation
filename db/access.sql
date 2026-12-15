REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE TEMPORARY ON DATABASE settlement FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO settlement_api, settlement_import, settlement_publisher, settlement_report;
GRANT TEMPORARY ON DATABASE settlement TO settlement_api, settlement_import;
GRANT SELECT ON cell_state TO settlement_api, settlement_import;
GRANT EXECUTE ON FUNCTION cell_write_gate(text) TO settlement_api, settlement_import;
GRANT EXECUTE ON FUNCTION recognize_payment(text,text,bigint,text,text,text,bigint,text) TO settlement_api, settlement_import;
GRANT SELECT,INSERT,UPDATE ON import_manifest, source_record, payment, payout, payout_leg, bank_deposit,
    pending_dependency, review_case, latest_explanation TO settlement_api, settlement_import;
GRANT DELETE ON pending_dependency TO settlement_api, settlement_import;
GRANT SELECT,INSERT ON evidence, rejected_row, source_delivery, parked_delivery, refund, allocation,
    deposit_explanation, review_action TO settlement_api, settlement_import;
GRANT SELECT ON journal, journal_line, account TO settlement_api, settlement_import;
GRANT INSERT ON outbox TO settlement_api, settlement_import;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO settlement_api, settlement_import;
GRANT EXECUTE ON FUNCTION post_journal(text,text,text[],bigint[],bigint,text,text) TO settlement_api, settlement_import;
GRANT SELECT ON reporting_view, reporting_watermark TO settlement_api;
GRANT SELECT ON outbox, import_manifest, bank_deposit, payout_leg, review_case TO settlement_publisher;
GRANT UPDATE(due_at,generation,lease_owner,lease_until,published_at,broker_receipt,last_error)
    ON outbox TO settlement_publisher;
GRANT INSERT,SELECT ON local_notification TO settlement_publisher;
GRANT SELECT,INSERT,UPDATE ON reporting_inbox, reporting_view, reporting_watermark, reporting_poison TO settlement_report;
GRANT SELECT ON outbox TO settlement_report;
GRANT SELECT ON deposit_explanation, reporting_checkpoint TO settlement_report;
