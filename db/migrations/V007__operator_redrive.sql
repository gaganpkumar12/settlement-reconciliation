ALTER TABLE reporting_poison ADD COLUMN redriven_at timestamptz;
ALTER TABLE reporting_poison ADD COLUMN redrive_receipt text;
ALTER TABLE payout ADD COLUMN current_effect text;
UPDATE payout SET current_effect='payout:'||id||':transit';
ALTER TABLE payout ALTER COLUMN current_effect SET NOT NULL;

CREATE TABLE reporting_checkpoint (
    namespace text, event_id uuid, PRIMARY KEY(namespace,event_id)
);
