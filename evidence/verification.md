# Settlement reconciliation verification

Verified locally on 11 December 2026 with Java 21, PostgreSQL 18.6 and a real single-node Kafka KRaft broker. Source commit `aecb36ad605e27ab711e3f4d1ce374ea9b01309d`. [Build and quickstart](../README.md)

| Round | Evidence |
| --- | --- |
| 01 · Tiny ledger | The oracle matched every golden journal and balance. A one-cent bank change made the executable fixture fail. B-2 showed 2,600 cents allocated and a 100-cent leg residual. [Fixture response](tiny-explanation.json) |
| 02 · PostgreSQL | Fresh and previous-schema Flyway runs passed. Empty, unbalanced and post-commit line mutations failed. Concurrent posting and refund tests preserved one winner and atomic rollback. The restricted import role booked all eight golden journals via the posting routine. [Database role proof](database-role-proof.json) |
| 03 · Intake | Made a duplicate, a conflicting stable ID and a malformed row visible as different dispositions. Tested resume after an interrupted chunk and both raw digests on a source conflict. |
| 04 · Matching | Passed 100 seeded arrival permutations, overlapping allocations, ambiguous matches, late refunds and a reviewed bank reversal. The HTTP probe checked 202, 409 and 422 outcomes, evidence access and historical B-2 snapshots. [HTTP evidence](api-proof.json) |
| 05 · Publisher | Confirmed the selected Kafka event independently, killed the publisher before the database success marker, and observed replay at a second offset and new lease generation. Also tested death before send and an unknown broker outcome. [Portfolio fault](fault-proof.jsonl) |
| 06 · Reporting | Tested offset redelivery after a database commit, stale snapshots and poison archival. Verified 80,549 events at the shuffled fault cut and a matching checkpoint rebuild hash. [Projection proof](projection-proof.jsonl) |
| 07 · Portfolio | Canonical and shuffled orders each offered 100,000 rows and admitted 85,000 unique receipts. The independent oracle found 59,988 journals, 63 open reviews, 10 pending dependencies and zero duplicate or imbalanced journals. Re-import increased deliveries to 200,000 with the same posting-key hash. [Canonical](verified.json) · [Shuffled](shuffled.json) · [Re-import](reimport.json) |
| 08 · AWS | Terraform formatting and offline validation passed. The ECR, S3, SQS, RDS/MSK, ECS and CloudWatch assets are ready for a sandbox configuration. Live deployment, SQS redrive and alarm activation await that sandbox. [Deployment runbook](../infra/README.md) |
| 09 · Restore | Restored an older PostgreSQL dump, fenced the old owner and replayed four verified input ranges including one later receipt. Financial checksum matched with zero lost effects. Local recovery took 83.0 seconds. [Restore proof](restore.json) |
| 10 · Cell profiling | Recorded three repeats for chunk settings 100, 500 and 1,000 on a small uniform fixture. The 260-row sample makes 500 and 1,000 equivalent for chunk count. Use larger samples and quiet, independent writers for tuning decisions. [Measurements](cell-benchmark.json) |
| 11 · Fleet | Verified a local two-cell pilot with an independent oracle. Ownership tests parked wrong and unknown routes and prevented redrive while the destination was fenced. AWS 1M qualification remains pending. [Pilot](fleet-benchmark.json) |
| 12 · Portfolio and soak | Produced a replay manifest, independent oracle, broker fault trace, rebuild hash and operator runbook. The two-hour soak and 5M qualification require an approved fleet. [Proof manifest](proof-manifest.json) |

## Observed runtimes

| Local proof | Result |
| --- | ---: |
| Canonical eight-lane ingestion | 302.7s for 100,000 deliveries |
| Shuffled eight-lane ingestion | 243.1s for 100,000 deliveries |
| Canonical re-import | 13.0s for 100,000 repeat deliveries |
| Tuned shuffled backlog recovery | 43.3s from publisher kill to current reporting |
| Independent shuffled replay proof | 45.9s including final offset readback |

The first full-backlog crash run took 112.7 seconds inside its drain command and 139.1 seconds including independent readback. The tuned run used larger publisher and reporting batches and a shorter isolated-test lease. These are elapsed times from local experiments with different arrival orders. [First fault run](canonical-fault-proof.jsonl)

## Reproduction and scope

- Final Maven command `mvn -B -ntp -Dtest=TinyTest,OpenApiTest,SettlementIT,KafkaIT,RoutingIT,PermutationIT package` passed 15 tests with zero failures.
- `java -jar target/settlement-reconciliation-1.0.0-SNAPSHOT.jar tiny` rendered the golden fixture. An isolated one-cent fixture change failed the balance assertion.
- `terraform -chdir=infra fmt -check`, `terraform -chdir=infra validate`, `docker compose config -q` and Python/shell syntax checks passed. Local integration used native PostgreSQL and embedded Kafka because the Docker daemon was unavailable.
- Flyway reported that its declared PostgreSQL support ended at major 17. The native PostgreSQL 18.6 migration tests passed. The AWS demo defaults to PostgreSQL 17 and Single-AZ, with Multi-AZ configurable.
- Local datasets contain simulated evidence. AWS rollout, PITR validation, cost measurement and production-scale qualification await the sandbox. Local ingest figures describe durable database intake and exclude the fleet qualification claim.
