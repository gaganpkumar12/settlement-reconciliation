# Settlement reconciliation

An end-to-end Java 21 project that reconciles simulated USD processor payouts to bank deposits. The explanation shows the cents booked, funds still in transit or unapplied, payout splits, and checksummed locators for the original payment, processor and bank evidence.

The golden fixture captures 10,000 cents, refunds 2,000, charges a 300-cent merchant-funded fee and expects 7,700 across two legs. The bank reports 5,000 and 2,600. The second leg is 100 cents short. A later 100-cent entry closes the shortfall while preserving the original 2,600-cent receipt.

## Run locally

Install Java 21 and Docker Compose. The replay, oracle and restore scripts also use Python 3 and PostgreSQL client tools.

```sh
make demo-tiny
make up
make seed
make run
```

With the app running, use another terminal.

```sh
curl -fsS http://127.0.0.1:8080/v1/deposits/B-2/explanation \
  -H 'Authorization: Bearer local-student-finance-only-2026'
curl -fsS http://127.0.0.1:8080/v1/review \
  -H 'Authorization: Bearer local-student-review-only-2026'
```

An HTTP 202 means the first projection is pending. A current response shows `freshness.status = CURRENT`, `allocated_cents = 2600`, `leg_variance_cents = -100` and all three evidence authorities. Use `?version=N` for historical snapshots. Reviewers can retrieve the original row at `/v1/evidence/{evidence_id}`. On AWS, `?object=true` returns a two-minute URL tied to the original S3 version. See [OpenAPI](api/src/main/resources/openapi.yaml).

Set distinct `SETTLEMENT_WRITE_TOKEN`, `SETTLEMENT_READ_TOKEN` and `SETTLEMENT_REVIEW_TOKEN` in shared deployments. `make down` stops Compose and retains service volumes.

## Architecture

```mermaid
flowchart LR
  Input["Payment, processor and bank records"] --> Archive["Versioned evidence archive"]
  Archive --> Import["Manifest and PostgreSQL COPY staging"]
  Import --> Ledger["Journal, guarded allocations and review"]
  Ledger --> Outbox["Transactional outbox"]
  Outbox --> Kafka["Kafka"]
  Outbox --> Review["SQS review notifications"]
  Kafka --> View["Reporting inbox and versioned view"]
  View --> API["Explanation API"]
  Archive --> API
```

One Maven build produces the API, import, publisher, report and migration image. A content-addressed filesystem archive supports local development. AWS uses versioned S3, SQS, private RDS/MSK and separate ECS roles. A reference-free deposit waits 24 hours and requires one exact eligible candidate. The simulator uses checked USD cents, a seven-day matching window with one day of lead tolerance, and one owning merchant cohort per payout family.

## Verification

See the [local verification report](evidence/verification.md) and the [interview rehearsal evidence](evidence/interview/results.md).

| Check | Command |
| --- | --- |
| Fixture and unit tests | `make test demo-tiny` |
| PostgreSQL migrations, rollback and races | `make test-db` |
| Intake and review behavior | `make test-ingest test-matching` |
| Real broker acknowledgment and process kill | `make test-publisher test-reporting` |
| Full corpus and independent oracle | `make replay-100k verify` |
| Crash with an unpublished portfolio backlog | `SETTLEMENT_ISOLATED_FAULT_TEST=true make demo-fault` |
| Rebuild reporting from an authoritative checkpoint | `make verify-projection` |
| Restore an older PostgreSQL dump and replay | `make drill-restore` |
| Cell and routed fleet experiments | `make bench-cell bench-fleet` |

Integration tests use Testcontainers by default. To use an existing PostgreSQL server, create a disposable database named `settlement_test` and set `TEST_DATABASE_URL`, `TEST_DATABASE_USER` and `TEST_DATABASE_PASSWORD`. The harness recreates this schema between tests. Maven starts a single-node Kafka KRaft broker on an ephemeral port for the broker tests.

Use clean databases for canonical and shuffled runs. Replay lanes preserve arrival order within each merchant cohort. Set `ORDER=shuffled` for the shuffled corpus. Change `RUN` to re-import the same evidence into the same database and check both deliveries with `OFFERED=200000 make verify`. Keep publishers stopped before the portfolio crash demo and give that experiment a fresh Kafka topic.

The seed-4217 corpus includes 100,000 deliveries, 85,000 unique records and 15,000 exact replays. Its oracle checks posting keys, journal balances, bank and leg cents, payout totals, open cases and pending prerequisites. Cohort routing, tunable batches and a bounded open-loop driver support larger experiments. The 1M and 5M rates require measured fleet qualification and approved costs.

- [Operator runbook](runbooks/operator.md)
- [AWS deployment and smoke test](infra/README.md)
- [Portfolio walkthrough](runbooks/demo.md)
- [Live interview demo and measured scaling run](runbooks/interview.md)
