# Settlement operator runbook

## Trace and resolve a receipt

1. Read the deposit explanation and freshness metadata. Record the deposit ID, version, offsets and UTC timestamps.
2. Retrieve each relevant evidence ID through the reviewer endpoint. Compare the archived amount and digest with the payout expectation.
3. Inspect the bank balance, allocated cents, leg residual and review case. Submit a specific allocation or correction and include the quoted version in `If-Match`. A 409 identifies a stale case or exhausted capacity.

```sql
SELECT id, observed, allocated, observed - allocated AS unapplied
FROM bank_deposit WHERE cell_id = 'demo' AND id = 'B-2';

SELECT id, expected, allocated, expected - allocated AS in_transit
FROM payout_leg WHERE cell_id = 'demo' AND payout_id = 'PO-001';

SELECT j.economic_effect_key, l.account_code, l.signed_cents, o.id AS event_id,
       o.generation, o.broker_receipt
FROM journal j
JOIN journal_line l ON l.journal_id = j.id
JOIN outbox o ON o.journal_id = j.id
WHERE j.cell_id = 'demo'
  AND (j.economic_effect_key LIKE '%B-2%' OR j.economic_effect_key = 'payout:PO-001:transit')
ORDER BY j.id, l.account_code;
```

## Triage lag and redelivery

- **Import.** Inspect the manifest cursor, object version, checksum and rejected rows. `ops orphans` lists uploads with no committed manifest when run with evidence-listing permissions.
- **Blocked import.** `GET /v1/imports/{id}` reports `BLOCKED` and a failure reason when archive validation fails after a chunk committed. The worker skips the manifest and keeps its committed rows and counters. Restore the original bytes at the recorded local key, or restore read access to the exact archived S3 version. Use the import worker's cell, database and evidence-store settings to run `java -jar "$JAR" ops resume-import "$MANIFEST_ID"`. The command verifies the original length and SHA-256 and returns the committed cursor. The next scan starts at the following row. If the original version is unrecoverable, keep the import blocked for incident recovery.
- **Publisher.** Compare unpublished age, lease generation and broker receipts. Use an independent consumer to confirm both offsets after a crash. Retry with the original event ID.
- **Reporting.** Compare the authoritative version, projected version and partition offsets. `make verify-projection` seeds a new namespace from a committed checkpoint, replays available Kafka records and checks the resulting hash.
- **Kafka poison.** Preserve the original event ID, namespace, topic, partition and offset. After deploying a parser fix, run `java -jar "$JAR" ops redrive-poison "$NAMESPACE" "$TOPIC" "$PARTITION" "$OFFSET"`. Verify the known outbox event, new broker receipt and reporting result. A delivery without an authoritative event requires an operator disposition.
- **SQS DLQ.** Record the message ID, manifest or case ID and failed parser version. After repair, scope the redrive and verify its durable effect. An SQS move task affects the whole selected DLQ.

## Restore and reopen

`make drill-restore` creates two isolated PostgreSQL databases, restores an older dump, replays the archived interval and retains the fenced source, reconstructed target and proof.

For RDS, record the fault, trusted restore point, writer identity, committed outbox cut and ECS task state. Stop affected writers, publishing and reporting. Run `ops fence <expected_epoch>` on the old writer when reachable and revoke its access path before redirecting traffic. Restore into isolated RDS by snapshot or PITR and keep the restored target reachable only by recovery operators.

Use `ops export-recovery <manifest>` to export a fenced source, or use the last trusted manifest with a separately retained audit for a lost writer. `ops recover <manifest>` verifies each exact object version and checksum, replays missing ranges with the original IDs, and compares the financial hash. A missing range, unfinished import, unrecoverable human decision or checksum mismatch blocks reopening. Close or explicitly reconcile the full interval.

If Kafka contains transactions absent from restored RDS, isolate the old read model and topic. Rebuild from a trusted, committed cut. Republish the recovered authoritative events with their outbox IDs. Verify each required event, the resulting projection and any external review notices, then run a new authorized payment and bank probe. Record operator signoff and measured RPO/RTO before reopening.

## Scale qualification

Start with three same-data repeats per chunk size on uniform, skewed and one-hot cohorts in `make bench-cell`. Compare chunk p95, verified unique rows/sec and WAL bytes per unique record. PostgreSQL reports WAL cluster-wide. Isolate the server to make the samples comparable. The local fleet experiment tests several cell IDs and a common ownership manifest. AWS capacity trials require independent writers and failure domains.

`bench/offer.py` accepts a finite multi-cell plan. Each JSONL record gives `at_seconds`, `cell`, `authority`, `rows`, `request_key` and a `file` or immutable object `pointer`. A target file maps cell IDs to HTTPS origins and environment names for writer tokens. Calibrate send lag first. Assign ownership before creating evidence and keep each payout family together.

Measure the local ceiling before stepping through 1k and 10k qualified rows/sec on a representative AWS cell. Record JVM CPU and GC, pool wait, database locks, WAL, commit latency, Kafka partition and byte rates, reporting freshness, S3 request rate, failover headroom and costs. At 15% duplicate delivery, 1M unique/sec needs at least 1.176M delivered/sec. Size the fleet using measured rates and confirm shared quotas.

Use ten minutes of warmup and three 30-minute steady windows. Require target goodput in every minute and under 10s p99 for durable completion and reporting. Add a two-hour soak and a separately scoped post-ack crash at the highest approved rate. `bench/qualify.py` checks measured evidence. Preserve input and oracle hashes, cost ceiling, region, time limits and immutable release and rollback digests. Stop when an invariant fails, lag keeps rising, freshness misses persist or projected cost exceeds the approved ceiling.
