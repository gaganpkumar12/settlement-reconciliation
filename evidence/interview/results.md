# Settlement reconciliation interview evidence

**Spotlight.** The bank recorded $26 against a $27 payout leg. A late $1 closed the shortfall, version 1 retained its evidence and original amount, and a second delivery of the $1 produced one duplicate receipt and one cash posting.

**Crash.** The selected event appeared at Kafka offsets 0 and 3 on partition 1. The publisher was killed after broker acknowledgment and before the outbox marker was written. The retry advanced the lease from generation 1 to 2. There was one journal and one reporting inbox record. Current reporting returned in 3.9s for this small demo.

[Spotlight transcript](spotlight.txt) · [Before](B-2-before.json) · [Source bank row](B-2-source.json) · [After](B-2-after.json) · [Archived version](B-2-historical.json) · [Crash transcript](fault.txt) · [Kafka evidence](fault.jsonl)

## Measured local scaling

The same 5,020 shuffled deliveries, including 4,267 distinct records, were processed three times with each topology. Every run passed the independent SQL oracle and made each Kafka-backed reporting projection current. All runs agreed on posting identities and the 3,010 journals. Results were captured on one host with independent PostgreSQL data directories and one shared Kafka broker.

| PostgreSQL writers | Median ledger batch | Median reporting-ready batch | Distinct inputs/sec | Reporting-ready speedup |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 9.4s | 12.2s | 349 | 1.00× |
| 2 | 7.1s | 11.2s | 382 | 1.09× |
| 4 | 7.5s | 13.9s | 308 | 0.88× |

**Interview wording.** “On my local fixed-workload benchmark, the fastest topology used 2 writers. Time to current reporting went from 12.2 to 11.2 seconds. The accounting oracle passed in every run.”

In a separate skewed rehearsal, one writer took 13.8s and four took 16.2s. That was one run per topology. A skewed workload routes most rows to one merchant owner, which limits the work extra writers can take on.

A larger, 20,020-delivery paired rehearsal finished in 41.9s at one writer and 29.0s at four. Both projections came current and both passed the same oracle. The paired run uses a larger balanced batch. The elapsed time includes application startup and downstream work.

The median time spent after ingest was 4.5s at one writer, 4.0s at two and 6.3s at four. This stage includes starting publication and reporting workers and waiting for the shared broker and database projections.

The timer includes JVM startup, ingest, database commits, outbox publication through Kafka and reporting drain. Writer and topic provisioning and the independent SQL audit occur outside the timer. The publication count can vary between topologies because routed batches can produce different numbers of intermediate snapshot versions. The input and final economic oracle remain fixed. The rates describe local batch completion. They include distinct inputs intentionally left pending, and the laptop and broker are shared resources. The 1M and 5M rows/sec figures are future qualification targets.

[All uniform runs](uniform-scaling.json) · [Skewed rehearsal](skewed-scaling.json) · [Larger paired run](larger-scaling.json) · [Independent SQL and reporting proofs](scaling-audits.json)

## The larger replay

The separate 100,000-delivery run verified 85,000 unique records, 59,988 journals and zero duplicate economic postings or imbalanced journals. Its tuned post-ack crash recovered current reporting in 43.3s. Use that proof to discuss correctness under volume and after a failure. [100,000-row verification](../verification.md)

## Reproduce the screen share

Start with the [six-minute walkthrough and commands](../../runbooks/interview.md). The laptop Docker broker hit topic-metadata and request timeouts during the first rehearsal. The final demo and comparable matrix used native PostgreSQL and a host KRaft broker. The separate 12,020-row Docker baseline remains available as a preliminary observation. [Preliminary sample](preliminary-run.json)
