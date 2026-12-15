# Settlement reconciliation interview demo

**Open with the money.** “A processor says a payout leg should be $27, but the bank shows $26. I can trace the missing dollar to the original records, close it when the late receipt arrives, and prove a duplicate delivery or worker crash cannot post it twice.”

## Before the call

Use a laptop with Java 21, Python 3, PostgreSQL client tools, and Docker running. From the project root, build once and start an isolated local stack. The demo runners create fresh temporary databases on that stack and write their evidence under `results/`.

```sh
make build
docker compose -p settlement-interview up -d --wait postgres kafka
```

Prepare two terminals. Leave the first one at the prompt before submitting the late bank receipt. Leave the second one at the prompt before triggering the publisher crash. Open your saved [scaling and recovery results](../evidence/interview/results.md) in a third tab for the architecture discussion.

```sh
# Terminal 1
python3 runbooks/interview.py spotlight --pause

# Terminal 2
python3 runbooks/interview.py fault --pause
```

Both demos can be rerun from their initial states. When the discussion is finished, `docker compose -p settlement-interview stop` stops this stack. The evidence files stay available. The spotlight directory contains the raw B-2 source row and the before, current and historical API responses.

If the Docker broker is slow on your laptop, you can use the real single-node Kafka test broker directly on the host. Keep the Compose PostgreSQL service running. Use a new address filename for each broker process.

```sh
mkdir -p results
docker compose -p settlement-interview up -d --wait postgres
./mvnw -q dependency:build-classpath -Dmdep.includeScope=test -Dmdep.outputFile=target/interview-classpath.txt
java -XX:ActiveProcessorCount=2 -Xmx512m \
  -cp "target/test-classes:$(cat target/interview-classpath.txt)" \
  settlement.LocalBroker results/interview-kafka-address interview-health
```

In the spotlight, crash and benchmark terminals, run `export SETTLEMENT_KAFKA_BOOTSTRAP="$(cat results/interview-kafka-address)"` before starting. Stop the broker terminal with `Ctrl+C` when finished. The rehearsal results used this host broker and native PostgreSQL.



### Native PostgreSQL option

On this workstation the native PostgreSQL tools are on the path. You can start a disposable writer outside Docker and use the same screen-share commands.

```sh
mkdir -p results/interview-postgres
(umask 077; printf '%s\n' settlement-dev-database-password > results/interview-postgres/password)
initdb -D results/interview-postgres/data -U settlement --no-locale --encoding=UTF8 \
  --auth-local=trust --auth-host=scram-sha-256 --pwfile=results/interview-postgres/password
rm results/interview-postgres/password
pg_ctl -D results/interview-postgres/data -l results/interview-postgres/server.log \
  -o '-h 127.0.0.1 -p 55438 -k /tmp' start
export SETTLEMENT_INTERVIEW_PG_PORT=55438
```

Use a new directory if this one already holds a database you want to keep. Stop it after the session with `pg_ctl -D results/interview-postgres/data -m fast stop`. For the benchmark, add `--engine native` to let the runner create and stop its own independent PostgreSQL processes.

## What to show in six minutes

| Time | Show | Say |
| --- | --- | --- |
| 0:00–0:40 | B-2 is $1 short. The original bank row records $26 and its digest verifies. | “The bank, processor and payment records answer different questions. The reconciliation explains how their amounts fit together.” |
| 0:40–1:35 | Press Enter to submit B-3, the late $1. The residual becomes zero. Open the before/after versions. | “B-2 still says $26. The newer explanation incorporates new evidence. I can reproduce what we knew before.” |
| 1:35–2:15 | Press Enter again to replay B-3 under a different import key. Show the duplicate count and the SQL result of one cash posting. | “A different delivery ID can carry the same bank event. The ledger identity comes from the source event.” |
| 2:15–3:45 | Trigger the real publisher crash. Point to two Kafka offsets and the unchanged journal and reporting inbox counts. | “Kafka acknowledged the write before the publisher died. On retry, the broker stores another copy. PostgreSQL independently proves one financial effect and one reporting inbox record.” |
| 3:45–5:15 | Compare the saved one-, two- and four-writer medians. Then show the 100,000-row oracle and recovery proof. | “I kept the total input and expected posting identities fixed, moved whole merchant cohorts between writers, and waited for Kafka projections to be current. The comparison shows where adding writers helped on this host.” |
| 5:15–6:00 | Discuss the next experiment. | “The laptop results help me choose a baseline. I’d repeat this on separate hosts with a steady offered load, measure p99 reporting freshness and lag, and rerun under a worker loss and merchant skew.” |

For a 90-second recruiter screen, show B-2, the late $1 and the duplicate. Mention the observed larger replay in a sentence. For a deeper technical discussion, leave the replay proof visible and open the posting transaction, outbox consumer, or routing code when asked. Keep the [posting transaction](../db/migrations/V004__outbox.sql), [consumer commit](../app/src/main/java/settlement/ReportingConsumer.java), and [ownership checks](../app/src/main/java/settlement/ImportService.java) open during the technical discussion.

## Reproduce the scaling comparison

Run the matrix before the interview. It creates isolated PostgreSQL writers and uses separate Kafka topics on the local broker. Run it while the demo terminals and other load tests are idle. Choose a new output directory for each comparison.

```sh
python3 bench/scale.py \
  target/settlement-reconciliation-1.0.0-SNAPSHOT.jar \
  results/interview-scale --families 250 --repeats 3
```

The runner uses identical shuffled input and the same independent oracle in every topology. It checks posting identities, account balances, payout and bank allocations, delivery dispositions, and readiness of every reporting projection. The timed batch starts just before launching ingest and ends after every drain finishes. It includes application startup, archive ingestion, database commits, publication and reporting. It excludes database/topic provisioning and the subsequent independent SQL audit. Use the median of three runs and keep the individual results available.

### What the numbers support

- **Replay volume.** Canonical and shuffled deliveries each exercised 100,000 rows and produced 59,988 journals with zero duplicate economic postings and zero imbalances. The tuned shuffled fault test took 43.3 seconds to make reporting current. [100,000-row proof](../evidence/verification.md)
- **Observed local scaling.** The comparison runs independent PostgreSQL writers on one host and shares one Kafka broker. Use the measured turnaround and its observed speedup. The workload includes planned duplicate and pending records. The rate uses distinct input rows from the verified corpus.
- **Future capacity.** The 1M and 5M rows/sec figures are design targets. An AWS claim needs results from independently provisioned writers, scheduled arrivals, p99 end-to-end freshness, backlog measurements, recovery and cost.

### Questions to practice out loud

- **“Why can Kafka deliver twice?”** It acknowledges independently of the database outbox mark. A crash in between leaves an eligible row. Stable journal keys and a unique inbox event ID make the retry safe at the effects that matter.
- **“What makes a cell independent?”** Each merchant cohort routes to a single owner and keeps its payout legs together. Separate writer resources allow independent cohorts to execute in parallel. A hot merchant stays on its owner to preserve the accounting boundary. The skewed test shows why traffic distribution matters.
- **“What does your oracle check?”** The generator independently derives posting keys, account totals, bank and payout-leg allocations, reviews, and pending dependencies. The verifier reads the committed tables separately. Equal totals alone could hide a duplicated or missing individual posting.
- **“What would you instrument next?”** Queue age and p99 time from scheduled offer to current reporting, plus per-cell database CPU, WAL and lock waits and Kafka throughput. Keep the money invariants checked while pushing the rate.
- **“What did you own?”** Walk through the identity keys, the accounting boundary and the injected failure. Be specific about the work you can explain and about AI assistance where it was used.

### Recovery follow-up

“An archive became corrupt after the first chunk committed. The worker kept picking that import and never reached the next one. Now it marks the partial import blocked, preserves its cursor and lets the queue advance. When the original evidence is restored and verified, the import resumes at the next row.”

`make test-ingest` runs the PostgreSQL regression. It checks that the healthy import finishes while the first is blocked and that recovery posts the remaining row once. [Operator recovery steps](operator.md)

### Backup if the live environment fails

Open the saved [spotlight transcript](../evidence/interview/spotlight.txt) and [fault transcript](../evidence/interview/fault.txt). Say they are from a rehearsal. Then use the underlying [accounting and broker evidence](../evidence/verification.md) to answer questions.

### Résumé bullet

Built and verified a Java, PostgreSQL and Kafka settlement ledger that reconciled 100,000 synthetic deliveries with zero duplicate postings or imbalances and recovered current reporting in 43.3 seconds after a publisher crash.
